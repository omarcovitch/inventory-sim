package sim

import (
	"encoding/json"
	"fmt"
	"time"

	"inventory/infra/wire"
)

const (
	queueNetBase = 1_000_000
	queueNetMean = 1_000_000
	jobLimit     = int64(15 * time.Minute)
)

type qmsg struct {
	id           string
	body         []byte
	group        string
	sentAt       int64
	visibleAt    int64
	inflight     bool
	receipt      string
	receipts     map[string]bool
	receiveCount int
	receivedAt   int64 // the latest delivery
	deleted      bool
	seq          uint64
}

type squeue struct {
	name       string
	fifo       bool
	job        bool
	visibility int64
	msgs       []*qmsg
	waiters    []*qwaiter
	groupBusy  map[string]bool
	ndeleted   int
}

type qwaiter struct {
	g    *gor
	max  int
	done bool
	q    *squeue
}

// Queues holds every queue.
type Queues struct {
	e     *Engine
	qs    map[string]*squeue
	seq   uint64
	recno uint64
}

func newQueues(e *Engine) *Queues {
	qs := &Queues{e: e, qs: map[string]*squeue{}}
	qs.define("discovery-jobs", false, true, jobLimit)
	qs.define("optimizer-jobs", false, true, jobLimit)
	qs.define("actions", false, false, int64(time.Minute))
	qs.define("agent-reports", true, false, int64(time.Minute))
	qs.define("connection-events", false, false, int64(time.Minute))
	qs.define("discovery-refresh", false, false, int64(time.Minute))
	return qs
}

func (qs *Queues) define(name string, fifo, job bool, vis int64) {
	qs.qs[name] = &squeue{name: name, fifo: fifo, job: job, visibility: vis, groupBusy: map[string]bool{}}
}

func (qs *Queues) isJob(name string) bool {
	q := qs.qs[name]
	return q != nil && q.job
}

func (qs *Queues) net() int64 {
	return queueNetBase + int64(qs.e.rng.ExpFloat64()*queueNetMean)
}

// push sends a message from inside the platform.
func (qs *Queues) push(name string, body []byte, group string, delay int64) {
	q := qs.qs[name]
	qs.seq++
	m := &qmsg{id: fmt.Sprintf("m%08d", qs.seq), body: body, group: group, sentAt: qs.e.now, visibleAt: qs.e.now + delay, receipts: map[string]bool{}, seq: qs.seq}
	if qs.e.chance(qs.e.cfg.Faults.QueueDelay) {
		m.visibleAt += qs.e.rng.Int64N(int64(30 * time.Second))
	}
	q.msgs = append(q.msgs, m)
	qs.e.at(m.visibleAt, func() { qs.wake(q) })
}

func (qs *Queues) submit(g *gor, op string, a *wire.QueueArgs) {
	e := qs.e
	q := qs.qs[a.Queue]
	if q == nil {
		e.resumeAt(e.now, g, errReply(wire.ErrCodeInvalid, "no queue named "+a.Queue))
		return
	}
	e.meter.queueOp(g.svc.name, op, a.Queue)
	if e.chance(e.cfg.Faults.QueueUnavailable) {
		e.resumeAt(e.now+qs.net()*2, g, errReply(wire.ErrCodeUnavailable, "queue unavailable"))
		return
	}
	switch op {
	case "queue.send", "queue.sendbatch":
		if len(a.Entries) == 0 || len(a.Entries) > 10 {
			e.resumeAt(e.now, g, errReply(wire.ErrCodeInvalid, "send 1 to 10 messages"))
			return
		}
		e.after(qs.net(), func() {
			errs := make([]wire.Error, len(a.Entries))
			for i, en := range a.Entries {
				if q.fifo && en.Group == "" {
					errs[i] = wire.Error{Code: wire.ErrCodeInvalid, Msg: "a FIFO queue needs a group"}
					continue
				}
				if len(en.Body) > 256<<10 {
					errs[i] = wire.Error{Code: wire.ErrCodeInvalid, Msg: "message too large"}
					continue
				}
				qs.push(q.name, en.Body, en.Group, en.Delay)
			}
			r := &wire.Reply{Queue: &wire.QueueReply{Errs: errs}}
			if op == "queue.send" && errs[0].Code != "" {
				r = &wire.Reply{Err: &errs[0]}
			}
			e.resumeAt(e.now+qs.net(), g, r)
		})
	case "queue.receive":
		max := a.Max
		if max <= 0 {
			max = 1
		}
		if max > 10 {
			max = 10
		}
		if q.job {
			max = 1
		}
		wait := a.Wait
		if wait > int64(20*time.Second) {
			wait = int64(20 * time.Second)
		}
		e.after(qs.net(), func() {
			w := &qwaiter{g: g, max: max, q: q}
			if qs.deliver(w) {
				return
			}
			q.waiters = append(q.waiters, w)
			e.after(wait, func() {
				if w.done {
					return
				}
				w.done = true
				e.resumeAt(e.now+qs.net(), g, &wire.Reply{Queue: &wire.QueueReply{}})
			})
		})
	case "queue.delete":
		e.after(qs.net(), func() {
			for _, r := range a.Receipts {
				qs.remove(g, q, r)
			}
			e.resumeAt(e.now+qs.net(), g, &wire.Reply{Queue: &wire.QueueReply{}})
		})
	default:
		e.resumeAt(e.now, g, errReply(wire.ErrCodeInvalid, "unknown queue call "+op))
	}
}

func (qs *Queues) available(q *squeue) []*qmsg {
	now := qs.e.now
	var out []*qmsg
	if q.fifo {
		// Only the oldest message of a group can be delivered, and only
		// while no message of the group is in flight.
		head := map[string]bool{}
		for _, m := range q.msgs {
			if m.deleted || head[m.group] {
				continue
			}
			head[m.group] = true
			if q.groupBusy[m.group] || m.inflight || m.visibleAt > now {
				continue
			}
			out = append(out, m)
		}
		return out
	}
	for _, m := range q.msgs {
		if !m.deleted && !m.inflight && m.visibleAt <= now {
			out = append(out, m)
		}
	}
	return out
}

// deliver gives w messages if any are visible.
func (qs *Queues) deliver(w *qwaiter) bool {
	e := qs.e
	q := w.q
	avail := qs.available(q)
	if len(avail) == 0 {
		return false
	}
	e.rng.Shuffle(len(avail), func(i, j int) { avail[i], avail[j] = avail[j], avail[i] })
	if len(avail) > w.max {
		avail = avail[:w.max]
	}
	w.done = true
	var out []wire.QMsg
	for _, m := range avail {
		qs.recno++
		m.receipt = fmt.Sprintf("r%08d", qs.recno)
		m.receipts[m.receipt] = true
		m.receiveCount++
		m.receivedAt = e.now
		m.inflight = true
		if q.fifo {
			q.groupBusy[m.group] = true
		}
		m.visibleAt = e.now + q.visibility
		mm, receipt := m, m.receipt
		e.at(m.visibleAt, func() {
			if mm.deleted || mm.receipt != receipt {
				return
			}
			mm.inflight = false
			if q.fifo {
				q.groupBusy[mm.group] = false
			}
			qs.wake(q)
		})
		if !q.fifo && e.chance(e.cfg.Faults.QueueDup) {
			qs.seq++
			dup := &qmsg{id: m.id, body: m.body, sentAt: m.sentAt, visibleAt: e.now + e.rng.Int64N(int64(10*time.Second)), receipts: map[string]bool{}, seq: qs.seq, receiveCount: m.receiveCount}
			q.msgs = append(q.msgs, dup)
			e.at(dup.visibleAt, func() { qs.wake(q) })
		}
		out = append(out, wire.QMsg{ID: m.id, Body: m.body, Receipt: m.receipt, ReceiveCount: m.receiveCount, Group: m.group, SentAt: m.sentAt})
		if q.job {
			qs.startJob(w.g, q, m)
		}
	}
	e.resumeAt(e.now+qs.net(), w.g, &wire.Reply{Queue: &wire.QueueReply{Msgs: out}})
	return true
}

func (qs *Queues) wake(q *squeue) {
	for len(q.waiters) > 0 {
		w := q.waiters[0]
		if w.done {
			q.waiters = q.waiters[1:]
			continue
		}
		if !qs.deliver(w) {
			return
		}
		q.waiters = q.waiters[1:]
	}
}

func (qs *Queues) remove(g *gor, q *squeue, receipt string) {
	for _, m := range q.msgs {
		if m.deleted || !m.receipts[receipt] {
			continue
		}
		m.deleted = true
		q.ndeleted++
		if q.name == "discovery-refresh" {
			rules.refreshAcked(qs.e.check, g.svc.name, m.body, m.receivedAt)
		}
		if q.fifo && m.inflight {
			q.groupBusy[m.group] = false
		}
		m.inflight = false
		if q.job && g.job != nil && g.job.msgID == m.id {
			qs.e.meter.jobEnd(g.job)
			g.deadline = 0
			g.job = nil
		}
		qs.wake(q)
		break
	}
	if q.ndeleted > 256 && q.ndeleted > len(q.msgs)/2 {
		live := q.msgs[:0]
		for _, m := range q.msgs {
			if !m.deleted {
				live = append(live, m)
			}
		}
		q.msgs = live
		q.ndeleted = 0
	}
}

type jobBody struct {
	Account string `json:"account"`
}

func (qs *Queues) startJob(g *gor, q *squeue, m *qmsg) {
	var jb jobBody
	_ = json.Unmarshal(m.body, &jb)
	g.deadline = qs.e.now + jobLimit
	g.job = qs.e.meter.jobStart(q.name, jb.Account, g.svc, m.id, m.receiveCount)
}
