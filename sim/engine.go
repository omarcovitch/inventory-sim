// Package sim is the simulator: the store, the queues, the cloud, the
// agents and the scheduler that runs the services' goroutines one at a time
// in simulated time.
package sim

import (
	"container/heap"
	"fmt"
	"math/rand/v2"
	"sort"
	"time"

	"inventory/infra/wire"
)

// Epoch is the simulated time the run starts at.
var Epoch = time.Date(2026, 3, 2, 8, 0, 0, 0, time.UTC).UnixNano()

const stuckAfter = 30 * time.Second // wall clock

type event struct {
	at  int64
	seq uint64
	fn  func()
}

type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(*event)) }
func (h *eventHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

type call struct {
	req   *wire.Request
	reply chan<- *wire.Reply
}

type svcInst struct {
	name    string
	replica int
	skew    int64
}

type gstate int

const (
	gTransit gstate = iota
	gRunning
	gBlocked
	gDone
)

type gor struct {
	id       int64
	svc      *svcInst
	state    gstate
	call     *call
	group    *group
	deadline int64
	job      *jobRun
	// work is what the goroutine took off a queue last, shared with the
	// goroutines it starts: the oracle asks what that work listed.
	work *workRun
}

// workRun follows what one piece of work listed, per "account|region".
type workRun struct {
	partial map[string]bool  // listed some volumes: by id or by tags
	full    map[string]bool  // listed every volume, to the last page
	first   map[string]int64 // when it first listed volumes there
}

func newWork() *workRun {
	return &workRun{partial: map[string]bool{}, full: map[string]bool{}, first: map[string]int64{}}
}

type group struct {
	id          int64
	limit       int
	active      int
	goWaiters   []*gor
	waitWaiters []*gor
}

type mutex struct {
	holder  int64
	waiters []*gor
}

// Engine runs one simulation.
type Engine struct {
	cfg    Config
	rng    *rand.Rand
	now    int64
	end    int64
	settle int64 // faults stop at this time
	seq    uint64
	events eventHeap

	inbox     chan *call
	gs        map[int64]*gor
	nextGID   int64
	running   *gor
	inTransit int
	arrived   []*call
	groups    map[int64]*group
	nextGroup int64
	mutexes   map[int64]*mutex
	nextMutex int64
	nextID    uint64
	svcs      []*svcInst

	shutdown bool
	fatal    string

	store  *Store
	queues *Queues
	cloud  *Cloud
	agents *Agents
	check  *Checker
	meter  *Meter
}

// New builds a simulation.
func New(cfg Config) *Engine {
	e := &Engine{
		cfg:     cfg,
		rng:     rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15)),
		now:     Epoch,
		inbox:   make(chan *call, 1024),
		gs:      map[int64]*gor{},
		groups:  map[int64]*group{},
		mutexes: map[int64]*mutex{},
	}
	e.end = Epoch + int64(cfg.Duration) + int64(cfg.Settle)
	e.settle = Epoch + int64(cfg.Duration)
	e.meter = newMeter(e)
	e.check = newChecker(e)
	e.store = newStore(e)
	e.queues = newQueues(e)
	e.cloud = newCloud(e)
	e.agents = newAgents(e)
	buildWorld(e)
	return e
}

// faultsOn reports whether faults may fire now: they stop for the settle
// period at the end.
func (e *Engine) faultsOn() bool { return e.now < e.settle }

func (e *Engine) chance(p float64) bool {
	if p <= 0 || !e.faultsOn() {
		return false
	}
	return e.rng.Float64() < p
}

func (e *Engine) at(t int64, fn func()) {
	e.seq++
	heap.Push(&e.events, &event{at: t, seq: e.seq, fn: fn})
}

func (e *Engine) after(d int64, fn func()) { e.at(e.now+d, fn) }

// Submit hands a call to the engine and waits for its reply.
func (e *Engine) Submit(req *wire.Request) *wire.Reply {
	ch := make(chan *wire.Reply, 1)
	e.inbox <- &call{req: req, reply: ch}
	return <-ch
}

// SubmitTo hands a call to the engine; its reply, carrying the request's
// Seq, goes to replies.
func (e *Engine) SubmitTo(req *wire.Request, replies chan<- *wire.Reply) {
	e.inbox <- &call{req: req, reply: replies}
}

func (e *Engine) replyNow(g *gor, c *call, r *wire.Reply) {
	r.Seq = c.req.Seq
	if g != nil {
		r.Now = e.now + g.svc.skew
	} else {
		r.Now = e.now
	}
	c.reply <- r
}

func errReply(code, msg string) *wire.Reply {
	return &wire.Reply{Err: &wire.Error{Code: code, Msg: msg}}
}

// resumeAt answers g's pending call at time t. g runs from then until its
// next call.
func (e *Engine) resumeAt(t int64, g *gor, r *wire.Reply) {
	e.at(t, func() {
		if g.state != gBlocked || g.call == nil {
			return
		}
		c := g.call
		g.call = nil
		g.state = gRunning
		e.running = g
		e.replyNow(g, c, r)
	})
}

func (e *Engine) newGor(svc *svcInst, parent *gor) *gor {
	e.nextGID++
	g := &gor{id: e.nextGID, svc: svc, state: gTransit}
	if parent != nil {
		g.deadline = parent.deadline
		g.job = parent.job
		g.work = parent.work
	}
	e.gs[g.id] = g
	e.inTransit++
	return g
}

// Run runs the simulation to its end and returns the report.
func (e *Engine) Run() *Report {
	e.waitHello()
	e.agents.start()
	e.startTimers()
	for !e.shutdown {
		e.settleCalls()
		if e.fatal != "" {
			break
		}
		sort.Slice(e.arrived, func(i, j int) bool { return e.arrived[i].req.GID < e.arrived[j].req.GID })
		batch := e.arrived
		e.arrived = nil
		for _, c := range batch {
			e.dispatch(e.gs[c.req.GID], c)
		}
		if len(e.events) == 0 {
			e.now = e.end
			break
		}
		ev := heap.Pop(&e.events).(*event)
		if ev.at > e.end {
			e.now = e.end
			break
		}
		if ev.at > e.now {
			e.now = ev.at
		}
		ev.fn()
	}
	e.stopAll()
	return e.report()
}

func (e *Engine) waitHello() {
	for {
		c := <-e.inbox
		if c.req.Op != "hello" || c.req.RT == nil {
			e.replyNow(nil, c, errReply(wire.ErrCodeMisuse, "first call must be hello"))
			continue
		}
		var roots []int64
		for _, s := range c.req.RT.Services {
			for i := 0; i < s.Replicas; i++ {
				// Replicas' clocks are off both ways: one of each pair runs ahead.
				skew := int64(e.rng.Float64() * float64(e.cfg.Faults.ClockSkew))
				if i%2 == 1 {
					skew = -skew
				}
				si := &svcInst{name: s.Name, replica: i, skew: skew}
				e.svcs = append(e.svcs, si)
				roots = append(roots, e.newGor(si, nil).id)
			}
		}
		e.replyNow(nil, c, &wire.Reply{RT: &wire.RTReply{Roots: roots}})
		return
	}
}

// settleCalls waits until no goroutine is running or starting, collecting
// the calls that arrive.
func (e *Engine) settleCalls() {
	for e.running != nil || e.inTransit > 0 {
		select {
		case c := <-e.inbox:
			e.accept(c)
		case <-time.After(stuckAfter):
			who := "a goroutine that is starting"
			if e.running != nil {
				who = fmt.Sprintf("%s/%d (goroutine %d)", e.running.svc.name, e.running.svc.replica, e.running.id)
			}
			e.fatal = fmt.Sprintf("%s made no infra call for %s of wall-clock time: it is blocked outside the runtime (sync, a channel, time.Sleep) or looping without infra calls", who, stuckAfter)
			return
		}
	}
}

// accept takes one call. Calls that answer at once are answered here; the
// running goroutine keeps running. Others are collected for dispatch.
func (e *Engine) accept(c *call) {
	g := e.gs[c.req.GID]
	if g == nil {
		e.replyNow(nil, c, errReply(wire.ErrCodeMisuse, fmt.Sprintf("call from unknown goroutine %d", c.req.GID)))
		return
	}
	if c.req.Op == "start" {
		if g.state != gTransit {
			e.replyNow(nil, c, errReply(wire.ErrCodeMisuse, "goroutine started twice"))
			return
		}
		e.inTransit--
		g.state = gBlocked
		g.call = c
		e.arrived = append(e.arrived, c)
		return
	}
	if g != e.running {
		e.fatal = fmt.Sprintf("%s/%d: goroutine %d made a call while another goroutine was running. A ctx was shared between goroutines: give each goroutine the ctx rt.Go or Group.Go passed it", g.svc.name, g.svc.replica, g.id)
		e.replyNow(nil, c, errReply(wire.ErrCodeMisuse, e.fatal))
		return
	}
	if e.immediate(g, c) {
		return
	}
	e.running = nil
	g.state = gBlocked
	g.call = c
	e.arrived = append(e.arrived, c)
}

// immediate handles runtime calls that do not wait. It reports false for
// calls that must be dispatched.
func (e *Engine) immediate(g *gor, c *call) bool {
	a := c.req.RT
	switch c.req.Op {
	case "spawn":
		child := e.newGor(g.svc, g)
		e.replyNow(g, c, &wire.Reply{RT: &wire.RTReply{GID: child.id}})
	case "newid":
		e.nextID++
		e.replyNow(g, c, &wire.Reply{RT: &wire.RTReply{ID: fmt.Sprintf("%s-%06x%04x", a.Prefix, e.nextID, e.rng.IntN(1<<16))}})
	case "group.new":
		e.nextGroup++
		e.groups[e.nextGroup] = &group{id: e.nextGroup, limit: a.Limit}
		e.replyNow(g, c, &wire.Reply{RT: &wire.RTReply{Group: e.nextGroup}})
	case "group.go":
		grp := e.groups[a.Group]
		if grp == nil {
			e.replyNow(g, c, errReply(wire.ErrCodeMisuse, "unknown group"))
			return true
		}
		if grp.limit > 0 && grp.active >= grp.limit {
			e.running = nil
			g.state = gBlocked
			g.call = c
			grp.goWaiters = append(grp.goWaiters, g)
			return true
		}
		e.replyNow(g, c, &wire.Reply{RT: &wire.RTReply{GID: e.groupChild(grp, g).id}})
	case "group.wait":
		grp := e.groups[a.Group]
		if grp == nil {
			e.replyNow(g, c, errReply(wire.ErrCodeMisuse, "unknown group"))
			return true
		}
		if grp.active == 0 {
			e.replyNow(g, c, &wire.Reply{RT: &wire.RTReply{}})
			return true
		}
		e.running = nil
		g.state = gBlocked
		g.call = c
		grp.waitWaiters = append(grp.waitWaiters, g)
	case "newmutex":
		e.nextMutex++
		e.mutexes[e.nextMutex] = &mutex{}
		e.replyNow(g, c, &wire.Reply{RT: &wire.RTReply{MID: e.nextMutex}})
	case "lock":
		m := e.mutexes[a.MID]
		if m == nil {
			e.replyNow(g, c, errReply(wire.ErrCodeMisuse, "unknown mutex"))
			return true
		}
		if m.holder == 0 {
			m.holder = g.id
			e.replyNow(g, c, &wire.Reply{RT: &wire.RTReply{}})
			return true
		}
		e.running = nil
		g.state = gBlocked
		g.call = c
		m.waiters = append(m.waiters, g)
	case "unlock":
		m := e.mutexes[a.MID]
		if m == nil || m.holder != g.id {
			e.replyNow(g, c, errReply(wire.ErrCodeMisuse, "unlock of a mutex this goroutine does not hold"))
			return true
		}
		m.holder = 0
		if len(m.waiters) > 0 {
			w := m.waiters[0]
			m.waiters = m.waiters[1:]
			m.holder = w.id
			e.resumeAt(e.now, w, &wire.Reply{RT: &wire.RTReply{}})
		}
		e.replyNow(g, c, &wire.Reply{RT: &wire.RTReply{}})
	case "crash":
		e.meter.crash(g.svc, a.Panic)
		e.replyNow(g, c, &wire.Reply{RT: &wire.RTReply{}})
	case "done":
		if a != nil && a.Panic != "" {
			e.meter.crash(g.svc, a.Panic)
		}
		e.running = nil
		g.state = gDone
		e.replyNow(g, c, &wire.Reply{RT: &wire.RTReply{}})
		e.goroutineDone(g)
	default:
		return false
	}
	return true
}

func (e *Engine) groupChild(grp *group, parent *gor) *gor {
	child := e.newGor(parent.svc, parent)
	child.group = grp
	grp.active++
	return child
}

func (e *Engine) goroutineDone(g *gor) {
	delete(e.gs, g.id)
	grp := g.group
	if grp == nil {
		return
	}
	grp.active--
	if len(grp.goWaiters) > 0 && (grp.limit == 0 || grp.active < grp.limit) {
		w := grp.goWaiters[0]
		grp.goWaiters = grp.goWaiters[1:]
		// Hold the slot now, but create the child only as the waiter
		// resumes: the engine waits for every created child to start, and
		// this one cannot start before its parent learns its id.
		grp.active++
		e.at(e.now, func() {
			if w.state != gBlocked || w.call == nil {
				grp.active--
				return
			}
			child := e.newGor(w.svc, w)
			child.group = grp
			c := w.call
			w.call = nil
			w.state = gRunning
			e.running = w
			e.replyNow(w, c, &wire.Reply{RT: &wire.RTReply{GID: child.id}})
		})
	}
	if grp.active == 0 {
		for _, w := range grp.waitWaiters {
			e.resumeAt(e.now, w, &wire.Reply{RT: &wire.RTReply{}})
		}
		grp.waitWaiters = nil
	}
}

// dispatch schedules a collected call.
func (e *Engine) dispatch(g *gor, c *call) {
	if g == nil {
		return
	}
	op := c.req.Op
	if op == "start" {
		e.resumeAt(e.now, g, &wire.Reply{RT: &wire.RTReply{Service: g.svc.name, Replica: g.svc.replica}})
		return
	}
	if op == "queue.receive" && c.req.Queue != nil {
		g.work = newWork()
	}
	if op == "queue.receive" && c.req.Queue != nil && e.queues.isJob(c.req.Queue.Queue) {
		// Taking the next job starts a new invocation: the last one is over.
		g.deadline, g.job = 0, nil
	}
	if g.deadline != 0 && e.now >= g.deadline {
		if g.job != nil {
			g.job.timedOut = true
		}
		e.resumeAt(e.now+int64(time.Second), g, errReply(wire.ErrCodeJobTimeout, "the job's time limit has passed"))
		return
	}
	switch {
	case op == "sleep":
		d := c.req.RT.D
		if d < 0 {
			d = 0
		}
		e.resumeAt(e.now+d, g, &wire.Reply{RT: &wire.RTReply{}})
	case c.req.Store != nil:
		e.store.submit(g, op, c.req.Store)
	case c.req.Queue != nil:
		e.queues.submit(g, op, c.req.Queue)
	case c.req.Cloud != nil:
		e.cloud.submit(g, op, c.req.Cloud)
	case c.req.Agent != nil:
		e.agents.post(g, c.req.Agent)
	default:
		e.resumeAt(e.now, g, errReply(wire.ErrCodeInvalid, "unknown call "+op))
	}
}

// stopAll answers every waiting call with shutdown, and keeps answering
// late calls until the services have stopped calling.
func (e *Engine) stopAll() {
	e.shutdown = true
	for _, g := range e.gs {
		if g.call != nil {
			e.replyNow(nil, g.call, &wire.Reply{Err: &wire.Error{Code: wire.ErrCodeShutdown, Msg: "simulation ended"}})
			g.call = nil
		}
	}
	go func() {
		for c := range e.inbox {
			e.replyNow(nil, c, &wire.Reply{Err: &wire.Error{Code: wire.ErrCodeShutdown, Msg: "simulation ended"}})
		}
	}()
}

func (e *Engine) svcName(g *gor) string {
	if g == nil {
		return "?"
	}
	return g.svc.name
}

func (e *Engine) clock(t int64) string {
	return time.Duration(t - Epoch).Truncate(time.Millisecond).String()
}
