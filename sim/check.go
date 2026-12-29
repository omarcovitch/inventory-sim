package sim

import (
	"fmt"
	"sort"
	"time"

	"inventory/infra/wire"
)

const maxExamples = 4

type violation struct {
	svc, kind string
	count     int
	examples  []string
}

// Checker watches every write for the rules the platform depends on, and
// compares the inventory with the truth at the end.
type Checker struct {
	e           *Engine
	viol        map[string]*violation
	order       []string
	transitions map[string]int // "svc|from|to"
	endState    []endFinding
	totalsBy    map[string]string // "volume|iops,tput" to the service that first recorded that performance
	staleSeen   map[string]int64  // managed volume id to the array change already reported stale

	// Freshness: customers' creates and deletes during the run, and when the
	// inventory first showed them.
	born, died       map[string]int64 // volume id to the time the customer created or deleted it
	bornSeen, diedAt map[string]int64 // volume id to the first live record, and the first deleted one
	// Writes to volume records, by service: all, and those that changed
	// nothing (but still moved updated_at, which a change feed reads).
	volWrites, noopWrites map[string]int
	// Discovery's volume writes, and those that changed none of the record's
	// own fields: what a change feed reading updated_at is charged for.
	feedWrites, feedNoops int
}

type endFinding struct {
	account, kind string
	count         int
	examples      []string
}

func newChecker(e *Engine) *Checker {
	return &Checker{e: e, viol: map[string]*violation{}, transitions: map[string]int{}, totalsBy: map[string]string{}, staleSeen: map[string]int64{},
		born: map[string]int64{}, died: map[string]int64{}, bornSeen: map[string]int64{}, diedAt: map[string]int64{},
		volWrites: map[string]int{}, noopWrites: map[string]int{}}
}

// customerCreated and customerDeleted note a change the customer made in the
// cloud, to time how long the inventory takes to show it.
func (c *Checker) customerCreated(id string) { c.born[id] = c.e.now }
func (c *Checker) customerDeleted(id string) { c.died[id] = c.e.now }

func (c *Checker) add(svc, kind, example string) {
	k := svc + "|" + kind
	v := c.viol[k]
	if v == nil {
		v = &violation{svc: svc, kind: kind}
		c.viol[k] = v
		c.order = append(c.order, k)
	}
	v.count++
	if len(v.examples) < maxExamples {
		v.examples = append(v.examples, c.e.clock(c.e.now)+" "+example)
	}
}

func sortedArrayIDs(m map[string]*array) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func totalsOf(d wire.Doc) perf {
	return perf{int(d["size_gib"].I), int(d["iops"].I), int(d["throughput"].I)}
}

func totalsChanged(bd, ad wire.Doc) bool {
	return bd == nil || totalsOf(bd) != totalsOf(ad)
}

// perfKey names a performance; a resize changes the size, so it is left out.
func perfKey(p perf) string { return fmt.Sprintf("%d,%d", p.iops, p.tput) }

func (p perf) String() string { return fmt.Sprintf("%d GiB, %d IOPS, %d MB/s", p.size, p.iops, p.tput) }

func str(d wire.Doc, f string) string {
	if d == nil {
		return ""
	}
	return d[f].S
}

func tval(d wire.Doc, f string) (int64, bool) {
	if d == nil {
		return 0, false
	}
	v, ok := d[f]
	if !ok || v.K != wire.KTime {
		return 0, false
	}
	return v.I, true
}

func (c *Checker) onWrite(writer, coll string, k key, before, after *sdoc, kind string, baseRev int64) {
	if writer == "seed" || writer == "collector" {
		return
	}
	var bd wire.Doc
	if before != nil {
		bd = before.d
	}
	switch coll {
	case "volumes":
		c.volumeWrite(writer, k, before, bd, after.d, kind, baseRev)
	case "connections":
		c.connectionWrite(writer, k, after.d)
	}
}

func (c *Checker) volumeWrite(w string, k key, before *sdoc, bd, ad wire.Doc, kind string, baseRev int64) {
	bs, as := str(bd, "status"), str(ad, "status")
	if bd == nil {
		bs = "(new)"
	}
	if bs != as {
		c.transitions[w+"|"+bs+"|"+as]++
	}
	c.volWrites[w]++
	if before != nil && sameUser(bd, ad) {
		c.noopWrites[w]++
	}
	id := k.id
	if _, ok := c.born[id]; ok && c.bornSeen[id] == 0 && as != "deleted" {
		c.bornSeen[id] = c.e.now
	}
	if _, ok := c.died[id]; ok && c.diedAt[id] == 0 && as == "deleted" {
		c.diedAt[id] = c.e.now
	}
	rules.volumeRules(c, w, k, before, bd, ad, bs, as, kind, baseRev)
}

func (c *Checker) connectionWrite(w string, k key, ad wire.Doc) {
	rules.connectionRules(c, w, k, ad)
}

func (c *Checker) onDelete(writer, coll string, k key, before *sdoc) {
	rules.deleteRules(c, writer, coll, k, before)
}

// finish compares the inventory with the cloud and the agents.
func (c *Checker) finish() {
	e := c.e
	rules.feedRules(c)
	vols := e.store.coll("volumes")
	conns := e.store.coll("connections")
	for _, acct := range e.cloud.order {
		a := e.cloud.accts[acct]
		found := map[string]*endFinding{}
		var kinds []string
		note := func(kind, ex string) {
			f := found[kind]
			if f == nil {
				f = &endFinding{account: acct, kind: kind}
				found[kind] = f
				kinds = append(kinds, kind)
			}
			f.count++
			if len(f.examples) < maxExamples {
				f.examples = append(f.examples, ex)
			}
		}
		seen := map[string]bool{}
		for _, r := range a.regions {
			for _, id := range r.volIDs {
				v := r.vols[id]
				if !v.alive() || e.now-v.visibleAt < int64(5*time.Minute) {
					continue
				}
				seen[id] = true
				want := c.expected(acct, v)
				d := vols.docs[key{acct, id}]
				if d == nil {
					note("volume missing from the inventory", id)
					continue
				}
				got := str(d.d, "status")
				if got == want {
					continue
				}
				if got == "deleted" {
					note("volume that exists recorded as deleted", id)
					continue
				}
				note(fmt.Sprintf("status %s, should be %s", got, want), id)
			}
		}
		for _, id := range vols.ids[acct] {
			d := vols.docs[key{acct, id}]
			st := str(d.d, "status")
			if st == "deleted" || seen[id] {
				continue
			}
			if act, ok := e.agents.replacing(id); ok {
				want := "migrating"
				if act.state == "succeeded" {
					want = "managed"
				}
				if st != want {
					note(fmt.Sprintf("status %s, should be %s", st, want), id)
				}
				if arr := e.agents.arrays[id]; arr != nil && st == "managed" && totalsOf(d.d) != arr.perf {
					note("managed volume's size or performance differs from its array's", id)
				}
				continue
			}
			v := e.cloud.vols[id]
			if v == nil || (!v.alive() && e.now-v.deletedAt > int64(25*time.Minute)) {
				note("record still live for a volume gone from the cloud", id)
			}
		}
		for _, ag := range e.agents.list[acct] {
			d := conns.docs[key{acct, ag.instance}]
			switch {
			case ag.connected && d == nil:
				note("connected agent has no connection record", ag.instance)
			case ag.connected && str(d.d, "connection_id") != ag.connID:
				note("connection record names an old socket", ag.instance)
			case !ag.connected && d != nil && e.now-ag.connectedAt > int64(5*time.Minute):
				note("disconnected agent still has a connection record", ag.instance)
			}
		}
		sort.Strings(kinds)
		for _, k := range kinds {
			c.endState = append(c.endState, *found[k])
		}
	}
}

func (c *Checker) expected(acct string, v *cvol) string {
	e := c.e
	if _, ok := e.agents.retired[v.ID]; ok {
		return "deleted" // the platform replaced its array; the agent deletes it soon
	}
	if v.Tags["platform:source"] != "" {
		return "member"
	}
	if act, ok := e.agents.replacing(v.ID); ok {
		if act.state == "succeeded" {
			return "managed"
		}
		return "migrating"
	}
	if v.AttachedTo == "" {
		return "detached"
	}
	if ag := e.agents.byInst[key{acct, v.AttachedTo}]; ag != nil && ag.connected {
		return "monitored"
	}
	return "unmonitored"
}
