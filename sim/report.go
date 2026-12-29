package sim

import (
	"fmt"
	"sort"
	"strings"
	"text/tabwriter"
	"time"
)

type svcMeter struct {
	storeOps    map[string]int
	examined    int64
	returned    int64
	bytes       int64
	writes      int64
	storeTime   int64
	latencies   []int64
	storeFaults map[string]int
	cloudCalls  map[string]int
	throttled   int
	queueOps    int
	posts       int
}

type jobRun struct {
	queue, account, svc string
	replica             int
	msgID               string
	receiveCount        int
	start, end          int64
	timedOut            bool
}

// Meter counts what each service costs.
type Meter struct {
	e       *Engine
	svcs    map[string]*svcMeter
	jobs    []*jobRun
	crashes map[string]int
	crashEx map[string]string
}

func newMeter(e *Engine) *Meter {
	return &Meter{e: e, svcs: map[string]*svcMeter{}, crashes: map[string]int{}, crashEx: map[string]string{}}
}

func (m *Meter) svc(name string) *svcMeter {
	s := m.svcs[name]
	if s == nil {
		s = &svcMeter{storeOps: map[string]int{}, storeFaults: map[string]int{}, cloudCalls: map[string]int{}}
		m.svcs[name] = s
	}
	return s
}

func (m *Meter) storeOp(svc, op string, w work) {
	s := m.svc(svc)
	s.storeOps[op]++
	s.examined += int64(w.examined)
	s.returned += int64(w.returned)
	s.bytes += int64(w.bytes)
	s.writes += int64(w.writes)
	s.storeTime += w.cost()
}

func (m *Meter) storeLatency(svc string, d int64) {
	s := m.svc(svc)
	if len(s.latencies) < 200000 {
		s.latencies = append(s.latencies, d)
	}
}

func (m *Meter) storeFault(svc, kind string) { m.svc(svc).storeFaults[kind]++ }
func (m *Meter) cloudCall(svc, op string)    { m.svc(svc).cloudCalls[op]++ }
func (m *Meter) throttled(svc string)        { m.svc(svc).throttled++ }
func (m *Meter) queueOp(svc, op, q string)   { m.svc(svc).queueOps++ }
func (m *Meter) agentPost(svc string)        { m.svc(svc).posts++ }

func (m *Meter) crash(si *svcInst, msg string) {
	m.crashes[si.name]++
	if _, ok := m.crashEx[si.name]; !ok {
		first := msg
		if i := strings.IndexByte(first, '\n'); i > 0 {
			first = first[:i]
		}
		m.crashEx[si.name] = first
	}
}

func (m *Meter) jobStart(queue, account string, si *svcInst, msgID string, receiveCount int) *jobRun {
	j := &jobRun{queue: queue, account: account, svc: si.name, replica: si.replica, msgID: msgID, receiveCount: receiveCount, start: m.e.now}
	m.jobs = append(m.jobs, j)
	return j
}

func (m *Meter) jobEnd(j *jobRun) {
	if j.end == 0 {
		j.end = m.e.now
	}
}

// Report is the outcome of a run.
type Report struct {
	Config      Config
	Wall        time.Duration
	Fatal       string
	Jobs        []JobStats
	EndState    []EndStateStat
	Violations  []ViolationStat
	Transitions []TransitionStat
	Arrays      ArrayStats
	Services    []ServiceStats
	Freshness   *Freshness `json:",omitempty"` // oracle runs only
	Noops       []NoopStat `json:",omitempty"` // oracle runs only
	Crashes     map[string]int
	CrashFirst  map[string]string
}

// JobStats summarizes one account's runs of one job queue.
type JobStats struct {
	Queue, Account        string
	Runs, Completed, Late int // Late: finished after the time limit, or never
	Redelivered           int
	P50, Max              time.Duration
}

// EndStateStat is one kind of disagreement with the truth at the end.
type EndStateStat struct {
	Account, Kind string
	Count         int
	Examples      []string
}

// ViolationStat is one broken rule.
type ViolationStat struct {
	Service, Kind string
	Count         int
	Examples      []string
}

// ArrayStats follows the managed volumes' arrays.
type ArrayStats struct {
	Managed, Resizes, Grows int
	// Changed: managed volumes whose array's IOPS or throughput is not what
	// the volume had when it was optimized.
	Changed int
}

// Freshness is how long the inventory took to show what customers did in the
// cloud during the run. A volume is "seen" when its record first exists and
// is not deleted, and "gone" when its record is first marked deleted. Volumes
// a customer created and then deleted before they were seen are left out.
type Freshness struct {
	Created, CreatedSeen int
	SeenP50, SeenP95     time.Duration
	SeenMax              time.Duration
	Deleted, DeletedGone int
	GoneP50, GoneP95     time.Duration
	GoneMax              time.Duration
}

// NoopStat counts one service's writes to volume records, and how many
// changed nothing. A consumer that reads the volumes index by updated_at, to
// find what changed, sees each of them as a change.
type NoopStat struct {
	Service           string
	Writes, Unchanged int
}

// TransitionStat counts one service's status changes.
type TransitionStat struct {
	Service, From, To string
	Count             int
}

// ServiceStats is one service's use of the infrastructure.
type ServiceStats struct {
	Service                    string
	StoreCalls                 int
	Examined, Returned, Writes int64
	MB                         float64
	StoreTime                  time.Duration
	P50, P99                   time.Duration
	StoreFaults                int
	CloudCalls, Throttled      int
	QueueCalls, Posts          int
}

func (e *Engine) report() *Report {
	r := &Report{Config: e.cfg, Fatal: e.fatal, Crashes: e.meter.crashes, CrashFirst: e.meter.crashEx}
	if e.fatal == "" {
		e.check.finish()
	}
	// jobs
	type jk struct{ q, a string }
	byKey := map[jk][]*jobRun{}
	var keys []jk
	for _, j := range e.meter.jobs {
		k := jk{j.queue, j.account}
		if _, ok := byKey[k]; !ok {
			keys = append(keys, k)
		}
		byKey[k] = append(byKey[k], j)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].q != keys[j].q {
			return keys[i].q < keys[j].q
		}
		return keys[i].a < keys[j].a
	})
	for _, k := range keys {
		js := JobStats{Queue: k.q, Account: k.a}
		var ds []int64
		for _, j := range byKey[k] {
			if j.start >= e.settle && j.end == 0 && e.now-j.start < jobLimit {
				continue // still running at the end, inside its limit
			}
			js.Runs++
			if j.receiveCount > 1 {
				js.Redelivered++
			}
			if j.end != 0 && j.end-j.start <= jobLimit && !j.timedOut {
				js.Completed++
				ds = append(ds, j.end-j.start)
			} else {
				js.Late++
			}
		}
		sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
		if len(ds) > 0 {
			js.P50 = time.Duration(ds[len(ds)/2])
			js.Max = time.Duration(ds[len(ds)-1])
		}
		r.Jobs = append(r.Jobs, js)
	}
	for _, f := range e.check.endState {
		r.EndState = append(r.EndState, EndStateStat{Account: f.account, Kind: f.kind, Count: f.count, Examples: f.examples})
	}
	for _, k := range e.check.order {
		if !e.cfg.Oracle {
			break // not even in the JSON
		}
		v := e.check.viol[k]
		r.Violations = append(r.Violations, ViolationStat{Service: v.svc, Kind: v.kind, Count: v.count, Examples: v.examples})
	}
	sort.SliceStable(r.Violations, func(i, j int) bool { return r.Violations[i].Service < r.Violations[j].Service })
	r.Arrays = ArrayStats{Managed: len(e.agents.arrays), Resizes: e.agents.resizes, Grows: e.agents.grows}
	for id, arr := range e.agents.arrays {
		if ask := e.agents.asks[id]; arr.iops != ask.iops || arr.tput != ask.tput {
			r.Arrays.Changed++
		}
	}
	for k, n := range e.check.transitions {
		p := strings.SplitN(k, "|", 3)
		r.Transitions = append(r.Transitions, TransitionStat{Service: p[0], From: p[1], To: p[2], Count: n})
	}
	sort.Slice(r.Transitions, func(i, j int) bool {
		a, b := r.Transitions[i], r.Transitions[j]
		if a.Service != b.Service {
			return a.Service < b.Service
		}
		if a.Count != b.Count {
			return a.Count > b.Count
		}
		if a.From != b.From {
			return a.From < b.From
		}
		return a.To < b.To
	})
	if e.cfg.Oracle { // like the violations
		f := e.freshness()
		r.Freshness = &f
		var writers []string
		for w := range e.check.volWrites {
			writers = append(writers, w)
		}
		sort.Strings(writers)
		for _, w := range writers {
			r.Noops = append(r.Noops, NoopStat{Service: w, Writes: e.check.volWrites[w], Unchanged: e.check.noopWrites[w]})
		}
	}
	var names []string
	for n := range e.meter.svcs {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		s := e.meter.svcs[n]
		st := ServiceStats{Service: n, Examined: s.examined, Returned: s.returned, Writes: s.writes,
			MB: float64(s.bytes) / 1e6, StoreTime: time.Duration(s.storeTime), Throttled: s.throttled, QueueCalls: s.queueOps, Posts: s.posts}
		for _, c := range s.storeOps {
			st.StoreCalls += c
		}
		for _, c := range s.storeFaults {
			st.StoreFaults += c
		}
		for _, c := range s.cloudCalls {
			st.CloudCalls += c
		}
		if len(s.latencies) > 0 {
			l := append([]int64(nil), s.latencies...)
			sort.Slice(l, func(i, j int) bool { return l[i] < l[j] })
			st.P50 = time.Duration(l[len(l)/2])
			st.P99 = time.Duration(l[len(l)*99/100])
		}
		r.Services = append(r.Services, st)
	}
	return r
}

// freshness measures the customers' changes against the inventory.
func (e *Engine) freshness() Freshness {
	c := e.check
	var f Freshness
	var seen, gone []int64
	for id, t := range c.born {
		if _, gone := c.died[id]; gone && c.bornSeen[id] == 0 {
			continue // deleted before it was ever seen
		}
		f.Created++
		if s := c.bornSeen[id]; s != 0 {
			f.CreatedSeen++
			seen = append(seen, s-t)
		}
	}
	for id, t := range c.died {
		if _, ours := c.born[id]; ours && c.bornSeen[id] == 0 {
			continue // created and deleted between two listings: no record to mark
		}
		f.Deleted++
		if g := c.diedAt[id]; g != 0 {
			f.DeletedGone++
			gone = append(gone, g-t)
		}
	}
	f.SeenP50, f.SeenP95, f.SeenMax = quantiles(seen)
	f.GoneP50, f.GoneP95, f.GoneMax = quantiles(gone)
	return f
}

func quantiles(xs []int64) (p50, p95, max time.Duration) {
	if len(xs) == 0 {
		return
	}
	sort.Slice(xs, func(i, j int) bool { return xs[i] < xs[j] })
	return time.Duration(xs[len(xs)/2]), time.Duration(xs[len(xs)*95/100]), time.Duration(xs[len(xs)-1])
}

func dur(d time.Duration) string {
	if d == 0 {
		return "-"
	}
	switch {
	case d < time.Millisecond:
		return fmt.Sprintf("%dµs", d.Microseconds())
	case d < time.Second:
		return fmt.Sprintf("%.1fms", float64(d)/1e6)
	case d < time.Minute:
		return fmt.Sprintf("%.1fs", d.Seconds())
	}
	return d.Truncate(time.Second).String()
}

// String renders the report. Violations appear only with the oracle on.
func (r *Report) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "Simulation: seed %d, world %s, %s of traffic then %s without faults, wall time %s\n",
		r.Config.Seed, r.Config.World, r.Config.Duration, r.Config.Settle, r.Wall.Truncate(time.Millisecond))
	if r.Fatal != "" {
		fmt.Fprintf(&b, "\nSTOPPED: %s\n", r.Fatal)
	}
	tw := tabwriter.NewWriter(&b, 2, 4, 2, ' ', 0)
	fmt.Fprintf(&b, "\nJobs (each run has %s; a run that is not deleted from its queue by then is late)\n", time.Duration(jobLimit))
	fmt.Fprintln(tw, "queue\taccount\truns\tcompleted\tlate\tredelivered\tp50\tmax")
	for _, j := range r.Jobs {
		fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%d\t%d\t%s\t%s\n", j.Queue, j.Account, j.Runs, j.Completed, j.Late, j.Redelivered, dur(j.P50), dur(j.Max))
	}
	tw.Flush()

	fmt.Fprintf(&b, "\nInventory compared with the cloud and the agents, at the end\n")
	if len(r.EndState) == 0 && r.Fatal == "" {
		fmt.Fprintln(&b, "  every record agrees")
	}
	for _, f := range r.EndState {
		fmt.Fprintf(&b, "  %-12s %-60s %6d   e.g. %s\n", f.Account, f.Kind, f.Count, strings.Join(f.Examples, ", "))
	}

	fmt.Fprintf(&b, "\nStatus changes written, by service\n")
	fmt.Fprintln(tw, "service\tfrom\tto\tcount")
	for _, t := range r.Transitions {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d\n", t.Service, t.From, t.To, t.Count)
	}
	tw.Flush()

	fmt.Fprintf(&b, "\nManaged volumes\n")
	fmt.Fprintf(&b, "  %d managed volumes at the end; %d resizes run, %d arrays grown by their agent; %d of the volumes have other IOPS or throughput than when they were optimized\n",
		r.Arrays.Managed, r.Arrays.Resizes, r.Arrays.Grows, r.Arrays.Changed)

	if r.Config.Oracle {
		fmt.Fprintf(&b, "\nFreshness: how long the inventory took to show what customers did in the cloud\n")
		fmt.Fprintf(&b, "  created volumes shown:  %d of %d   p50 %s   p95 %s   max %s\n", r.Freshness.CreatedSeen, r.Freshness.Created,
			dur(r.Freshness.SeenP50), dur(r.Freshness.SeenP95), dur(r.Freshness.SeenMax))
		fmt.Fprintf(&b, "  deleted volumes marked: %d of %d   p50 %s   p95 %s   max %s\n", r.Freshness.DeletedGone, r.Freshness.Deleted,
			dur(r.Freshness.GoneP50), dur(r.Freshness.GoneP95), dur(r.Freshness.GoneMax))

		fmt.Fprintf(&b, "\nWrites to volume records that changed nothing (they still move updated_at)\n")
		fmt.Fprintln(tw, "service\twrites\tunchanged")
		for _, n := range r.Noops {
			fmt.Fprintf(tw, "%s\t%d\t%d\n", n.Service, n.Writes, n.Unchanged)
		}
		tw.Flush()

		fmt.Fprintf(&b, "\nRule violations (oracle)\n")
		if len(r.Violations) == 0 {
			fmt.Fprintln(&b, "  none")
		}
		for _, v := range r.Violations {
			fmt.Fprintf(&b, "  %-13s %-75s %6d\n", v.Service, v.Kind, v.Count)
			for _, ex := range v.Examples {
				fmt.Fprintf(&b, "  %13s   %s\n", "", ex)
			}
		}
	}

	fmt.Fprintf(&b, "\nInfrastructure use, by service\n")
	fmt.Fprintln(tw, "service\tstore calls\tdocs examined\tdocs returned\tMB returned\twrites\tstore time\tstore p50\tstore p99\tstore errors\tcloud calls\tthrottled\tqueue calls\tagent posts")
	for _, s := range r.Services {
		fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%.1f\t%d\t%s\t%s\t%s\t%d\t%d\t%d\t%d\t%d\n", s.Service, s.StoreCalls, s.Examined, s.Returned, s.MB, s.Writes,
			dur(s.StoreTime), dur(s.P50), dur(s.P99), s.StoreFaults, s.CloudCalls, s.Throttled, s.QueueCalls, s.Posts)
	}
	tw.Flush()
	if len(r.Crashes) > 0 {
		fmt.Fprintf(&b, "\nCrashes\n")
		for svc, n := range r.Crashes {
			fmt.Fprintf(&b, "  %-13s %d   first: %s\n", svc, n, r.CrashFirst[svc])
		}
	}
	return b.String()
}
