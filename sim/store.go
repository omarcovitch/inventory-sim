package sim

import (
	"slices"
	"sort"
	"time"

	"inventory/infra/wire"
)

// Store cost model, in nanoseconds of store time.
const (
	storeSlots       = 8
	costBase         = 150_000
	costPerExamined  = 1_500
	costPerByte      = 5
	costPerWrite     = 40_000
	storeNetBase     = 300_000
	storeNetMean     = 200_000
	storeTimeoutWait = 2_000_000_000
)

type key struct{ account, id string }

type fieldWrite struct {
	svc string
	rev int64
}

type sdoc struct {
	d       wire.Doc
	writers map[string]fieldWrite
	size    int // docBytes of d, once computed
}

func (d *sdoc) bytes() int {
	if d.size == 0 {
		d.size = docBytes(d.d)
	}
	return d.size
}

func (d *sdoc) rev() int64 { return d.d["rev"].I }

type coll struct {
	name     string
	docs     map[key]*sdoc
	ids      map[string][]string // account to sorted ids
	accounts []string
	indexes  [][]string
}

// Store is the document store.
type Store struct {
	e     *Engine
	colls map[string]*coll
	busy  int
	waitq []func()
	// caller is the replica whose call is being applied, and callerG its
	// goroutine, for the oracle.
	caller  *svcInst
	callerG *gor
}

var storeFields = map[string]bool{"created_at": true, "updated_at": true, "rev": true}

func newStore(e *Engine) *Store {
	s := &Store{e: e, colls: map[string]*coll{}}
	s.define("volumes", [][]string{{"account", "id"}, {"account", "status"}, {"account", "attached_to"}, {"account", "updated_at"}, {"account", "source_id"}})
	s.define("connections", [][]string{{"account", "id"}})
	s.define("accounts", [][]string{{"account", "id"}})
	return s
}

func (s *Store) define(name string, idx [][]string) {
	s.colls[name] = &coll{name: name, docs: map[key]*sdoc{}, ids: map[string][]string{}, indexes: idx}
}

func (s *Store) coll(name string) *coll {
	c := s.colls[name]
	if c == nil {
		c = &coll{name: name, docs: map[key]*sdoc{}, ids: map[string][]string{}, indexes: [][]string{{"account", "id"}}}
		s.colls[name] = c
	}
	return c
}

func (c *coll) insertKey(k key) {
	ids, ok := c.ids[k.account]
	if !ok {
		i := sort.SearchStrings(c.accounts, k.account)
		c.accounts = append(c.accounts, "")
		copy(c.accounts[i+1:], c.accounts[i:])
		c.accounts[i] = k.account
	}
	i := sort.SearchStrings(ids, k.id)
	ids = append(ids, "")
	copy(ids[i+1:], ids[i:])
	ids[i] = k.id
	c.ids[k.account] = ids
}

func (c *coll) removeKey(k key) {
	ids := c.ids[k.account]
	i := sort.SearchStrings(ids, k.id)
	if i < len(ids) && ids[i] == k.id {
		c.ids[k.account] = append(ids[:i], ids[i+1:]...)
	}
}

func (s *Store) netDelay() int64 {
	d := storeNetBase + int64(s.e.rng.ExpFloat64()*storeNetMean)
	if s.e.chance(s.e.cfg.Faults.StoreSlow) {
		d += 50_000_000 + s.e.rng.Int64N(2_950_000_000)
	}
	return d
}

func (s *Store) acquire(fn func()) {
	if s.busy < storeSlots {
		s.busy++
		fn()
		return
	}
	s.waitq = append(s.waitq, fn)
}

func (s *Store) release() {
	s.busy--
	if len(s.waitq) > 0 {
		fn := s.waitq[0]
		s.waitq = s.waitq[1:]
		s.busy++
		fn()
	}
}

// submit runs a service's store call: network, a store slot, the work,
// network back.
func (s *Store) submit(g *gor, op string, a *wire.StoreArgs) {
	e := s.e
	f := e.cfg.Faults
	start := e.now
	svc := g.svc.name
	if e.chance(f.StoreUnavailable) {
		e.meter.storeFault(svc, "unavailable")
		e.resumeAt(e.now+s.netDelay()*2, g, errReply(wire.ErrCodeUnavailable, "store unavailable"))
		return
	}
	timeout := e.chance(f.StoreTimeout)
	applied := !timeout || e.rng.IntN(2) == 0
	e.after(s.netDelay(), func() {
		s.acquire(func() {
			var rep *wire.Reply
			var cost int64 = costBase
			if applied {
				s.caller, s.callerG = g.svc, g
				rep, cost = s.apply(svc, op, a)
				s.caller, s.callerG = nil, nil
			}
			e.after(cost, func() {
				s.release()
				if timeout {
					e.meter.storeFault(svc, "timeout")
					e.resumeAt(start+storeTimeoutWait, g, errReply(wire.ErrCodeTimeout, "store call timed out"))
					return
				}
				back := s.netDelay()
				e.meter.storeLatency(svc, e.now+back-start)
				e.resumeAt(e.now+back, g, rep)
			})
		})
	})
}

type work struct {
	examined int
	returned int
	bytes    int
	writes   int
}

func (w work) cost() int64 {
	return costBase + int64(w.examined)*costPerExamined + int64(w.bytes)*costPerByte + int64(w.writes)*costPerWrite
}

func (s *Store) apply(svc, op string, a *wire.StoreArgs) (*wire.Reply, int64) {
	c := s.coll(a.Coll)
	var w work
	rep := &wire.Reply{Store: &wire.StoreReply{}}
	sr := rep.Store
	fail := func(code, msg string) (*wire.Reply, int64) {
		return errReply(code, msg), w.cost()
	}
	for _, cond := range a.Where {
		if len(cond.Vs) > 1000 {
			return fail(wire.ErrCodeInvalid, "an In condition takes at most 1000 values")
		}
	}
	switch op {
	case "store.get":
		if d := c.docs[key{a.Account, a.ID}]; d != nil {
			w.examined = 1
			sr.Found = true
			sr.Doc = project(d.d, a.Fields)
			w.returned, w.bytes = 1, docBytes(sr.Doc)
		}
	case "store.find":
		limit := a.Limit
		if limit == 0 {
			limit = 100
		}
		if limit < 0 || limit > 1000 || a.Skip < 0 {
			return fail(wire.ErrCodeInvalid, "Limit must be 1 to 1000")
		}
		q := s.query(c, a.Where, limit, a.Skip, a.After)
		w.examined = q.examined
		for _, d := range q.docs {
			p := project(d.d, a.Fields)
			sr.Docs = append(sr.Docs, p)
			if len(a.Fields) == 0 {
				w.bytes += d.bytes()
			} else {
				w.bytes += docBytes(p)
			}
		}
		w.returned = len(sr.Docs)
		sr.Next = q.next
	case "store.count":
		q := s.query(c, a.Where, 0, 0, "")
		w.examined = q.examined
		sr.N = len(q.docs)
	case "store.put":
		r, err := s.put(svc, c, a.Doc, a.If)
		if err != nil {
			return fail(err.Code, err.Msg)
		}
		w.examined, w.writes = 1, 1
		sr.Result = r
	case "store.update":
		w.examined, w.writes = 1, 1
		sr.Result = s.update(svc, c, key{a.Account, a.ID}, a.Set, a.SetOnInsert, a.Unset, a.If, a.Upsert)
	case "store.updatemany":
		q := s.query(c, a.Where, 0, 0, "")
		w.examined = q.examined
		for _, d := range q.docs {
			k := key{d.d["account"].S, d.d["id"].S}
			s.update(svc, c, k, a.Set, nil, nil, nil, false)
			w.writes++
		}
		sr.N = len(q.docs)
	case "store.delete":
		w.examined, w.writes = 1, 1
		sr.Result = s.remove(svc, c, key{a.Account, a.ID}, a.If)
	case "store.bulk":
		if len(a.Ops) > 500 {
			return fail(wire.ErrCodeInvalid, "a bulk call takes at most 500 writes")
		}
		for _, o := range a.Ops {
			w.examined++
			if s.e.chance(s.e.cfg.Faults.StoreBulkPartial) {
				s.e.meter.storeFault(svc, "bulk item failed")
				sr.Results = append(sr.Results, wire.ItemResult{Err: &wire.Error{Code: wire.ErrCodeUnavailable, Msg: "bulk item failed"}})
				continue
			}
			w.writes++
			switch o.Kind {
			case "put":
				r, err := s.put(svc, c, o.Doc, o.If)
				if err != nil {
					r.Err = err
				}
				r.Doc = nil
				sr.Results = append(sr.Results, r)
			case "update":
				sr.Results = append(sr.Results, s.update(svc, c, key{o.Account, o.ID}, o.Set, o.SetOnInsert, o.Unset, o.If, o.Upsert))
			case "delete":
				sr.Results = append(sr.Results, s.remove(svc, c, key{o.Account, o.ID}, o.If))
			default:
				sr.Results = append(sr.Results, wire.ItemResult{Err: &wire.Error{Code: wire.ErrCodeInvalid, Msg: "unknown bulk op " + o.Kind}})
			}
		}
	default:
		return fail(wire.ErrCodeInvalid, "unknown store call "+op)
	}
	s.e.meter.storeOp(svc, op, w)
	return rep, w.cost()
}

func docBytes(d wire.Doc) int {
	n := 0
	for k, v := range d {
		n += len(k) + 4
		if v.K == wire.KString {
			n += len(v.S)
		} else {
			n += 8
		}
	}
	return n
}

// project returns the requested fields. Stored documents are never changed
// in place, so a full read shares the stored map.
func project(d wire.Doc, fields []string) wire.Doc {
	if len(fields) == 0 {
		return d
	}
	out := wire.Doc{}
	out["account"] = d["account"]
	out["id"] = d["id"]
	for _, f := range fields {
		if v, ok := d[f]; ok {
			out[f] = v
		}
	}
	return out
}

type queryResult struct {
	docs     []*sdoc
	next     string
	examined int
}

func isRange(op wire.CondOp) bool {
	switch op {
	case wire.OpLt, wire.OpLte, wire.OpGt, wire.OpGte, wire.OpOlderThan, wire.OpNewerThan:
		return true
	}
	return false
}

// indexPrefix returns how many of the best index's fields the conditions
// cover, and those fields.
// indexPrefixes returns, for each index the query can use, the fields it
// covers; only the candidates that cover the most fields.
func indexPrefixes(c *coll, where []wire.Cond) [][]string {
	var best [][]string
	most := 0
	for _, idx := range c.indexes {
		m := 0
		for i, f := range idx {
			eq, rng := false, false
			for _, cd := range where {
				if cd.Field != f {
					continue
				}
				if cd.Op == wire.OpEq || cd.Op == wire.OpIn {
					eq = true
				} else if isRange(cd.Op) {
					rng = true
				}
			}
			if eq {
				m = i + 1
				continue
			}
			if rng {
				m = i + 1
			}
			break
		}
		switch {
		case m == 0:
		case m > most:
			most = m
			best = [][]string{idx[:m]}
		case m == most:
			// Indexes that cover the same fields examine the same documents.
			if !slices.ContainsFunc(best, func(b []string) bool { return slices.Equal(b, idx[:m]) }) {
				best = append(best, idx[:m])
			}
		}
	}
	return best
}

// query runs a read. Like a real planner that races candidate plans, when
// several indexes cover equally many fields it uses the one that examines
// the fewest documents.
func (s *Store) query(c *coll, where []wire.Cond, limit, skip int, after string) queryResult {
	cands := indexPrefixes(c, where)
	switch len(cands) {
	case 0:
		return s.queryWith(c, where, nil, limit, skip, after)
	case 1:
		return s.queryWith(c, where, cands[0], limit, skip, after)
	}
	best, fewest := 0, -1
	for i, cand := range cands {
		n := s.queryWith(c, where, cand, 0, 0, after).examined
		if fewest < 0 || n < fewest {
			best, fewest = i, n
		}
	}
	return s.queryWith(c, where, cands[best], limit, skip, after)
}

func (s *Store) queryWith(c *coll, where []wire.Cond, covered []string, limit, skip int, after string) queryResult {
	var res queryResult
	var idxConds []wire.Cond
	for _, cd := range where {
		for _, f := range covered {
			if cd.Field == f {
				idxConds = append(idxConds, cd)
			}
		}
	}
	accts := c.accounts
	var idList []string // set when the index covers id
	for _, cd := range where {
		if len(covered) == 0 || cd.Field != "account" {
			continue
		}
		switch cd.Op {
		case wire.OpEq:
			accts = []string{cd.V.S}
		case wire.OpIn:
			accts = nil
			for _, v := range cd.Vs {
				accts = append(accts, v.S)
			}
			sort.Strings(accts)
		}
	}
	if len(covered) == 2 && covered[1] == "id" {
		for _, cd := range where {
			if cd.Field == "id" && cd.Op == wire.OpEq {
				idList = []string{cd.V.S}
			} else if cd.Field == "id" && cd.Op == wire.OpIn {
				idList = nil
				for _, v := range cd.Vs {
					idList = append(idList, v.S)
				}
				sort.Strings(idList)
			}
		}
	}
	afterAcct, afterID, hasAfter := splitCursor(after)
	for _, acct := range accts {
		if hasAfter && acct < afterAcct {
			continue
		}
		ids := c.ids[acct]
		if idList != nil {
			ids = idList
		}
		start := 0
		if hasAfter && acct == afterAcct {
			start = sort.Search(len(ids), func(i int) bool { return ids[i] > afterID })
		}
		for i := start; i < len(ids); i++ {
			d := c.docs[key{acct, ids[i]}]
			if d == nil {
				continue
			}
			if len(covered) > 0 && !s.matchAll(d.d, idxConds) {
				continue
			}
			res.examined++
			if !s.matchAll(d.d, where) {
				continue
			}
			if skip > 0 {
				skip--
				continue
			}
			res.docs = append(res.docs, d)
			if limit > 0 && len(res.docs) == limit {
				res.next = acct + "\x00" + ids[i]
				return res
			}
		}
	}
	return res
}

func splitCursor(s string) (string, string, bool) {
	for i := 0; i < len(s); i++ {
		if s[i] == 0 {
			return s[:i], s[i+1:], true
		}
	}
	return "", "", false
}

func (s *Store) matchAll(d wire.Doc, conds []wire.Cond) bool {
	for _, c := range conds {
		if !s.match(d, c) {
			return false
		}
	}
	return true
}

func present(v wire.Value, ok bool) bool { return ok && v.K != wire.KNull }

func equal(a, b wire.Value) bool {
	if a.K != b.K {
		return false
	}
	switch a.K {
	case wire.KString:
		return a.S == b.S
	case wire.KInt, wire.KTime:
		return a.I == b.I
	case wire.KBool:
		return a.B == b.B
	}
	return true
}

// compare returns -1, 0, 1, or 2 when the values do not compare.
func compare(a, b wire.Value) int {
	if a.K != b.K {
		return 2
	}
	switch a.K {
	case wire.KString:
		switch {
		case a.S < b.S:
			return -1
		case a.S > b.S:
			return 1
		}
		return 0
	case wire.KInt, wire.KTime:
		switch {
		case a.I < b.I:
			return -1
		case a.I > b.I:
			return 1
		}
		return 0
	case wire.KBool:
		if a.B == b.B {
			return 0
		}
		if !a.B {
			return -1
		}
		return 1
	}
	return 2
}

func (s *Store) match(d wire.Doc, c wire.Cond) bool {
	v, ok := d[c.Field]
	has := present(v, ok)
	switch c.Op {
	case wire.OpExists:
		return has
	case wire.OpNotExists:
		return !has
	case wire.OpEq:
		if c.V.K == wire.KNull {
			return !has
		}
		return has && equal(v, c.V)
	case wire.OpNe:
		if c.V.K == wire.KNull {
			return has
		}
		return !has || !equal(v, c.V)
	case wire.OpIn, wire.OpNin:
		in := false
		for _, x := range c.Vs {
			if (x.K == wire.KNull && !has) || (has && equal(v, x)) {
				in = true
				break
			}
		}
		return in == (c.Op == wire.OpIn)
	case wire.OpLt, wire.OpLte, wire.OpGt, wire.OpGte:
		if !has {
			return false
		}
		r := compare(v, c.V)
		switch c.Op {
		case wire.OpLt:
			return r == -1
		case wire.OpLte:
			return r == -1 || r == 0
		case wire.OpGt:
			return r == 1
		default:
			return r == 1 || r == 0
		}
	case wire.OpOlderThan:
		return has && v.K == wire.KTime && v.I < s.e.now-c.V.I
	case wire.OpNewerThan:
		return has && v.K == wire.KTime && v.I >= s.e.now-c.V.I
	}
	return false
}

func userFields(d wire.Doc) wire.Doc {
	out := wire.Doc{}
	for k, v := range d {
		if !storeFields[k] && v.K != wire.KNull {
			out[k] = v
		}
	}
	return out
}

// write stores a new version of a document and runs the checks.
func (s *Store) write(writer string, c *coll, k key, before *sdoc, fields wire.Doc, kind string, baseRev int64) *sdoc {
	now := s.e.now
	nd := userFields(fields)
	nd["account"] = wire.Value{K: wire.KString, S: k.account}
	nd["id"] = wire.Value{K: wire.KString, S: k.id}
	rev := int64(1)
	created := now
	writers := map[string]fieldWrite{}
	var old wire.Doc
	if before != nil {
		rev = before.rev() + 1
		created = before.d["created_at"].I
		for f, fw := range before.writers {
			writers[f] = fw
		}
		old = before.d
	}
	nd["created_at"] = wire.Value{K: wire.KTime, I: created}
	nd["updated_at"] = wire.Value{K: wire.KTime, I: now}
	nd["rev"] = wire.Value{K: wire.KInt, I: rev}
	for f, v := range nd {
		if storeFields[f] {
			continue
		}
		if ov, ok := old[f]; !ok || !equal(ov, v) {
			writers[f] = fieldWrite{svc: writer, rev: rev}
		}
	}
	for f := range old {
		if _, ok := nd[f]; !ok && !storeFields[f] {
			writers[f] = fieldWrite{svc: writer, rev: rev}
		}
	}
	nsd := &sdoc{d: nd, writers: writers}
	s.e.check.onWrite(writer, c.name, k, before, nsd, kind, baseRev)
	if before == nil {
		c.insertKey(k)
	}
	c.docs[k] = nsd
	return nsd
}

func (s *Store) put(writer string, c *coll, doc wire.Doc, ifc []wire.Cond) (wire.ItemResult, *wire.Error) {
	k := key{doc["account"].S, doc["id"].S}
	if k.account == "" || k.id == "" {
		return wire.ItemResult{}, &wire.Error{Code: wire.ErrCodeInvalid, Msg: "a document needs account and id"}
	}
	before := c.docs[k]
	if len(ifc) > 0 {
		var bd wire.Doc
		if before != nil {
			bd = before.d
		}
		if !s.matchAll(bd, ifc) {
			return wire.ItemResult{}, &wire.Error{Code: "condition_failed", Msg: "condition failed"}
		}
	}
	baseRev := int64(-1)
	if v, ok := doc["rev"]; ok && v.K == wire.KInt {
		baseRev = v.I
	}
	modified := before == nil || !sameUser(before.d, doc)
	nd := s.write(writer, c, k, before, doc, "put", baseRev)
	return wire.ItemResult{Matched: before != nil, Modified: modified, Inserted: before == nil, Doc: nd.d}, nil
}

func sameUser(a, b wire.Doc) bool {
	ua, ub := userFields(a), userFields(b)
	if len(ua) != len(ub) {
		return false
	}
	for k, v := range ua {
		if w, ok := ub[k]; !ok || !equal(v, w) {
			return false
		}
	}
	return true
}

func (s *Store) update(writer string, c *coll, k key, set, setOnInsert wire.Doc, unset []string, ifc []wire.Cond, upsert bool) wire.ItemResult {
	before := c.docs[k]
	if before == nil {
		if !upsert || k.account == "" || k.id == "" {
			return wire.ItemResult{}
		}
		nd := wire.Doc{}
		for f, v := range setOnInsert {
			nd[f] = v
		}
		for f, v := range set {
			nd[f] = v
		}
		s.write(writer, c, k, nil, nd, "update", -1)
		return wire.ItemResult{Inserted: true, Modified: true}
	}
	if !s.matchAll(before.d, ifc) {
		return wire.ItemResult{}
	}
	nd := userFields(before.d)
	for f, v := range set {
		if storeFields[f] || f == "account" || f == "id" {
			continue
		}
		if v.K == wire.KNull {
			delete(nd, f)
			continue
		}
		nd[f] = v
	}
	for _, f := range unset {
		delete(nd, f)
	}
	modified := !sameUser(before.d, nd)
	s.write(writer, c, k, before, nd, "update", -1)
	return wire.ItemResult{Matched: true, Modified: modified}
}

func (s *Store) remove(writer string, c *coll, k key, ifc []wire.Cond) wire.ItemResult {
	before := c.docs[k]
	if before == nil || !s.matchAll(before.d, ifc) {
		return wire.ItemResult{}
	}
	s.e.check.onDelete(writer, c.name, k, before)
	delete(c.docs, k)
	c.removeKey(k)
	return wire.ItemResult{Matched: true, Modified: true}
}

// internalUpdate is a write by a part of the platform outside services/
// (the collector), applied directly.
func (s *Store) internalUpdate(writer, coll string, k key, set wire.Doc) bool {
	c := s.coll(coll)
	r := s.update(writer, c, k, set, nil, nil, nil, false)
	s.e.meter.storeOp(writer, "store.update", work{examined: 1, writes: 1})
	return r.Matched
}

// seed writes a document as it stood before the run started.
func (s *Store) seed(coll string, d wire.Doc, updatedAgo int64) {
	c := s.coll(coll)
	k := key{d["account"].S, d["id"].S}
	nd := userFields(d)
	nd["created_at"] = wire.Value{K: wire.KTime, I: s.e.now - updatedAgo - int64(30*24*time.Hour)}
	nd["updated_at"] = wire.Value{K: wire.KTime, I: s.e.now - updatedAgo}
	nd["rev"] = wire.Value{K: wire.KInt, I: 1}
	writers := map[string]fieldWrite{}
	for f := range nd {
		writers[f] = fieldWrite{svc: "seed", rev: 1}
	}
	if c.docs[k] == nil {
		c.insertKey(k)
	}
	c.docs[k] = &sdoc{d: nd, writers: writers}
}

func (s *Store) doc(coll string, k key) wire.Doc {
	if d := s.coll(coll).docs[k]; d != nil {
		return d.d
	}
	return nil
}
