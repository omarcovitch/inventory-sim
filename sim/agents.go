package sim

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"time"

	"inventory/infra/wire"
)

const (
	agentNet        = 15_000_000
	agentTimeout    = int64(5 * time.Second)
	actionStep      = int64(30 * time.Second)
	collectorPeriod = int64(time.Minute)
	// Customers install the agent on more instances as they go: this
	// fraction of the instances without one, per hour.
	agentInstallHour = 0.06
	// A resize is quicker than replacing a volume: no data leaves the
	// instance's volumes.
	resizeStep = int64(15 * time.Second)
	// The agent keeps an old array this long after switching to the new
	// one, then deletes its members.
	retireAfter  = int64(2 * time.Minute)
	retireJitter = int64(2 * time.Minute)
)

type agentState struct {
	account, instance, region string
	connected                 bool
	connID                    string
	connectedAt               int64
	skew                      int64
	busy                      *action
	buffered                  []agentReport
	managed                   map[string]bool // source volumes this agent manages
}

type action struct {
	id, volume string
	kind       string
	agent      *agentState
	state      string // running, succeeded
	progress   int
	members    []string
	srcDeleted bool
	want       perf // the array the command asked for
}

// perf is an array's size and performance, or a volume's.
type perf struct{ size, iops, tput int }

// array is the members holding a managed volume's data. Its size is its
// members'; its IOPS and throughput are what the command asked for: the
// members are provisioned at least that, at the cloud's floors.
type array struct {
	id      string // the action that built it
	members []string
	perf
	// The agent grows an array in place when it runs low on space, and
	// tells no one: discovery sees the new sizes.
	grownAt, preGrow int
	changed          int64 // when it was switched to or last grown
}

// The agent grows an array that is this full by half, unless an action is
// running on it.
const growAt = 0.9

type agentReport struct {
	Account      string    `json:"account"`
	Instance     string    `json:"instance"`
	ConnectionID string    `json:"connection_id"`
	ActionID     string    `json:"action_id"`
	VolumeID     string    `json:"volume_id"`
	State        string    `json:"state"`
	Progress     int       `json:"progress"`
	At           time.Time `json:"at"`
	Members      []string  `json:"members,omitempty"`
	SizeGiB      int       `json:"size_gib,omitempty"`
	IOPS         int       `json:"iops,omitempty"`
	Throughput   int       `json:"throughput,omitempty"`
	Reason       string    `json:"reason,omitempty"`
}

type agentCommand struct {
	ActionID   string `json:"action_id"`
	Kind       string `json:"kind"`
	VolumeID   string `json:"volume_id"`
	SizeGiB    int    `json:"size_gib"`
	IOPS       int    `json:"iops"`
	Throughput int    `json:"throughput"`
}

type connEvent struct {
	Kind         string    `json:"kind"`
	Account      string    `json:"account"`
	Instance     string    `json:"instance"`
	ConnectionID string    `json:"connection_id"`
	At           time.Time `json:"at"`
}

// Agents are the agents on customer instances, and the collector pipeline
// that records their utilization.
type Agents struct {
	e         *Engine
	byInst    map[key]*agentState
	list      map[string][]*agentState // per account
	actions   map[string]*action       // by volume id: the latest action
	collected map[string]int64         // volume id to the last utilization the collector wrote
	connSeq   int

	arrays  map[string]*array  // managed volume id to its current array
	prev    map[string]*array  // managed volume id to the array its current one replaced
	asks    map[string]perf    // managed volume id to its first array: the performance it keeps
	retired map[string]string  // member of a replaced array, still in the cloud, to its volume
	used    map[string]float64 // volume id to GiB of data
	growth  map[string]float64 // volume id to its data's growth, per hour
	burst   map[string]int64   // volume id to the end of its data burst
	resizes int
	grows   int
}

// Now and then a volume's data grows fast for a while (a backup, a log
// storm): faster than the optimizer comes round.
const (
	dataBurstEvery  = int64(2 * time.Hour)
	dataBurstLen    = int64(10 * time.Minute)
	dataBurstGrowth = 3.0 // per hour
)

func newAgents(e *Engine) *Agents {
	return &Agents{e: e, byInst: map[key]*agentState{}, list: map[string][]*agentState{}, actions: map[string]*action{}, collected: map[string]int64{},
		arrays: map[string]*array{}, prev: map[string]*array{}, asks: map[string]perf{}, retired: map[string]string{},
		used: map[string]float64{}, growth: map[string]float64{}, burst: map[string]int64{}}
}

func (as *Agents) newConnID() string {
	as.connSeq++
	return fmt.Sprintf("conn-%07d", as.connSeq)
}

func (as *Agents) add(acct, region, instance string) *agentState {
	a := &agentState{account: acct, instance: instance, region: region, connected: true, connID: as.newConnID(),
		connectedAt: as.e.now - int64(time.Hour), managed: map[string]bool{},
		skew: int64((as.e.rng.Float64()*2 - 1) * float64(2*time.Second))}
	as.byInst[key{acct, instance}] = a
	as.list[acct] = append(as.list[acct], a)
	return a
}

// start begins the collector and the reconnect churn.
func (as *Agents) start() {
	e := as.e
	for _, acct := range e.cloud.order {
		for _, a := range as.list[acct] {
			a := a
			var tick func()
			tick = func() {
				as.collect(a)
				e.after(collectorPeriod, tick)
			}
			e.after(e.rng.Int64N(collectorPeriod), tick)
		}
		as.churn(acct)
		as.installs(acct)
	}
}

// installs has the customer install the agent on instances without one.
func (as *Agents) installs(acct string) {
	e := as.e
	a := e.cloud.accts[acct]
	var next func()
	next = func() {
		var bare []*cinst
		for _, r := range a.regions {
			for _, id := range r.instIDs {
				if in := r.insts[id]; !in.agent {
					bare = append(bare, in)
				}
			}
		}
		if len(bare) == 0 {
			return
		}
		rate := agentInstallHour * float64(len(bare)) / float64(time.Hour)
		e.after(int64(e.rng.ExpFloat64()/rate), func() {
			as.install(acct, bare[e.rng.IntN(len(bare))])
			next()
		})
	}
	next()
}

// install starts a new agent on in: it connects and starts reporting.
func (as *Agents) install(acct string, in *cinst) {
	e := as.e
	if in.agent {
		return
	}
	in.agent = true
	a := as.add(acct, in.Region, in.ID)
	a.connectedAt = e.now
	as.sendEvent(a, "connect", a.connID)
	var tick func()
	tick = func() {
		as.collect(a)
		e.after(collectorPeriod, tick)
	}
	e.after(e.rng.Int64N(collectorPeriod), tick)
}

func (as *Agents) churn(acct string) {
	e := as.e
	agents := as.list[acct]
	if len(agents) == 0 {
		return
	}
	var next func()
	next = func() {
		rate := e.cfg.Faults.AgentReconnectHour * float64(len(agents)) / float64(time.Hour)
		if !e.faultsOn() {
			rate = DefaultFaults().AgentReconnectHour * float64(len(agents)) / float64(time.Hour)
		}
		if rate <= 0 {
			return
		}
		e.after(int64(e.rng.ExpFloat64()/rate), func() {
			a := agents[e.rng.IntN(len(agents))]
			if a.connected {
				as.reconnect(a)
			}
			next()
		})
	}
	next()
}

func (as *Agents) reconnect(a *agentState) {
	e := as.e
	old := a.connID
	a.connected = false
	if !e.chance(e.cfg.Faults.AgentDisconnectLost) {
		as.sendEvent(a, "disconnect", old)
	}
	e.after(int64(time.Second)+e.rng.Int64N(int64(30*time.Second)), func() {
		a.connected = true
		a.connID = as.newConnID()
		a.connectedAt = e.now
		as.sendEvent(a, "connect", a.connID)
		buf := a.buffered
		a.buffered = nil
		for _, r := range buf {
			as.send(a, r)
		}
	})
}

func (as *Agents) sendEvent(a *agentState, kind, conn string) {
	b, _ := json.Marshal(connEvent{Kind: kind, Account: a.account, Instance: a.instance, ConnectionID: conn, At: time.Unix(0, as.e.now+a.skew).UTC()})
	as.e.queues.push("connection-events", b, "", 0)
}

// collect is the utilization pipeline: once a minute it stamps every
// volume the agent reports on, without moving updated_at.
func (as *Agents) collect(a *agentState) {
	if !a.connected {
		return
	}
	e := as.e
	now := e.now
	r := e.cloud.accts[a.account].byName[a.region]
	stamp := func(id string, capacity int) {
		k := key{a.account, id}
		used := as.grow(id, capacity)
		d := e.store.coll("volumes").docs[k]
		if d == nil {
			return
		}
		// A direct field write: the collector is another team's pipeline,
		// and it leaves updated_at alone (that field says the inventory
		// changed, and a utilization sample is not that).
		// Documents are immutable once stored: write a new version.
		rev := d.rev() + 1
		nd := make(wire.Doc, len(d.d))
		for f, v := range d.d {
			nd[f] = v
		}
		nd["last_utilization_at"] = wire.Value{K: wire.KTime, I: now}
		nd["used_gib"] = wire.Value{K: wire.KInt, I: int64(used)}
		nd["rev"] = wire.Value{K: wire.KInt, I: rev}
		d.d = nd
		d.size = 0
		d.writers["last_utilization_at"] = fieldWrite{svc: "collector", rev: rev}
		d.writers["used_gib"] = fieldWrite{svc: "collector", rev: rev}
		as.collected[id] = now
		e.meter.storeOp("collector", "store.update", work{examined: 1, writes: 1})
	}
	for _, id := range e.cloud.attachedTo(r, a.instance) {
		if v := e.cloud.vols[id]; v != nil && v.Tags["platform:source"] == "" {
			stamp(id, v.SizeGiB)
		}
	}
	for _, id := range sortedKeys(a.managed) {
		if arr := as.arrays[id]; arr != nil {
			stamp(id, arr.size)
			if act := as.actions[id]; as.used[id] > growAt*float64(arr.size) && (act == nil || act.state == "succeeded") {
				as.growInPlace(arr)
			}
		}
	}
}

// growInPlace adds half again to an array's capacity, member by member.
func (as *Agents) growInPlace(arr *array) {
	add := ceilDiv(arr.size, 2)
	arr.preGrow, arr.grownAt, arr.changed = arr.size, int(as.e.now/int64(time.Second)), as.e.now
	for i, id := range arr.members {
		if v := as.e.cloud.vols[id]; v != nil {
			v.SizeGiB += split(add, len(arr.members), i)
		}
	}
	arr.size += add
	as.grows++
}

// split is member i's share of x over n members: they add up to x.
func split(x, n, i int) int {
	s := x / n
	if i < x%n {
		s++
	}
	return s
}

// grow moves a volume's data on by one collector period and returns it, in
// whole GiB. Data never outgrows the space it has.
func (as *Agents) grow(id string, capacity int) int {
	e := as.e
	u, ok := as.used[id]
	if !ok {
		u = float64(capacity) * (0.2 + 0.45*e.rng.Float64())
		as.growth[id] = -0.2 + 0.8*e.rng.Float64()
	}
	if e.faultsOn() { // customers stop changing things for the settle period
		g := as.growth[id]
		if e.now < as.burst[id] {
			g = dataBurstGrowth
		} else if e.rng.Float64() < float64(collectorPeriod)/float64(dataBurstEvery) {
			as.burst[id] = e.now + dataBurstLen
		}
		u *= 1 + g*float64(collectorPeriod)/float64(time.Hour)
	}
	u = math.Max(1, math.Min(u, float64(capacity)))
	as.used[id] = u
	return int(math.Ceil(u))
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// post delivers a command from the platform to an agent.
func (as *Agents) post(g *gor, a *wire.AgentArgs) {
	e := as.e
	e.meter.agentPost(g.svc.name)
	e.after(agentNet, func() {
		ag := as.byInst[key{a.Account, a.Instance}]
		if ag == nil || !ag.connected {
			e.resumeAt(e.now+agentNet, g, errReply(wire.ErrCodeGone, "no connection"))
			return
		}
		switch {
		case e.chance(e.cfg.Faults.AgentPostLost):
			e.resumeAt(e.now+agentTimeout, g, errReply(wire.ErrCodeTimeout, "timeout"))
			return
		case e.chance(e.cfg.Faults.AgentPostAmbiguous):
			as.receive(ag, a.Body)
			e.resumeAt(e.now+agentTimeout, g, errReply(wire.ErrCodeTimeout, "timeout"))
			return
		}
		as.receive(ag, a.Body)
		e.resumeAt(e.now+agentNet, g, &wire.Reply{})
	})
}

func (as *Agents) report(a *agentState, act *action, actionID, volume, state, reason string) {
	r := agentReport{Account: a.account, Instance: a.instance, ActionID: actionID, VolumeID: volume, State: state, Reason: reason}
	if act != nil {
		r.Progress = act.progress
		r.Members = act.members
		if state == "succeeded" {
			if arr := as.arrays[act.volume]; arr != nil && arr.id == act.id {
				r.SizeGiB, r.IOPS, r.Throughput = arr.size, arr.iops, arr.tput
			}
		}
	}
	r.At = time.Unix(0, as.e.now+a.skew).UTC()
	if as.e.chance(as.e.cfg.Faults.AgentReportLost) {
		return
	}
	if !a.connected {
		a.buffered = append(a.buffered, r)
		return
	}
	as.send(a, r)
}

func (as *Agents) send(a *agentState, r agentReport) {
	r.ConnectionID = a.connID
	b, _ := json.Marshal(r)
	as.e.queues.push("agent-reports", b, a.connID, 0)
}

func (as *Agents) receive(a *agentState, body []byte) {
	e := as.e
	var cmd agentCommand
	if json.Unmarshal(body, &cmd) != nil || (cmd.Kind != "optimize" && cmd.Kind != "resize") {
		as.report(a, nil, cmd.ActionID, cmd.VolumeID, "failed", "unknown command")
		return
	}
	if act := as.actions[cmd.VolumeID]; act != nil {
		if act.id == cmd.ActionID {
			as.report(a, act, act.id, act.volume, act.state, "")
			return
		}
		if cmd.Kind == "optimize" || act.state != "succeeded" {
			as.report(a, nil, cmd.ActionID, cmd.VolumeID, "rejected", "volume already has action "+act.id+" ("+act.state+")")
			return
		}
	}
	if a.busy != nil {
		as.report(a, nil, cmd.ActionID, cmd.VolumeID, "pending", "instance busy with action "+a.busy.id)
		return
	}
	if cmd.SizeGiB <= 0 || cmd.IOPS < 0 || cmd.Throughput < 0 {
		as.report(a, nil, cmd.ActionID, cmd.VolumeID, "failed", "the command does not describe an array")
		return
	}
	want := perf{cmd.SizeGiB, cmd.IOPS, cmd.Throughput}
	act := &action{id: cmd.ActionID, volume: cmd.VolumeID, kind: cmd.Kind, agent: a, state: "running", want: want}
	if cmd.Kind == "resize" {
		if !a.managed[cmd.VolumeID] || as.arrays[cmd.VolumeID] == nil {
			as.report(a, nil, cmd.ActionID, cmd.VolumeID, "failed", "not a managed volume on this instance")
			return
		}
		rules.resizeAsked(e.check, a.account, cmd.VolumeID, want, as.asks[cmd.VolumeID])
		as.actions[cmd.VolumeID] = act
		a.busy = act
		as.report(a, act, act.id, act.volume, "running", "")
		as.stepResize(act)
		return
	}
	v := e.cloud.vols[cmd.VolumeID]
	if v == nil || !v.alive() || v.AttachedTo != a.instance {
		as.report(a, nil, cmd.ActionID, cmd.VolumeID, "failed", "volume not attached to this instance")
		return
	}
	as.actions[cmd.VolumeID] = act
	a.busy = act
	as.report(a, act, act.id, act.volume, "running", "")
	as.step(act, v)
}

// build creates the members of act's array.
func (as *Agents) build(act *action) {
	e := as.e
	a := act.agent
	for i := 0; i < arrayMembers; i++ {
		m := e.cloud.createVolume(a.account, a.region, member(act.want, i, act.volume, act.id, a.instance, e.cloud.newID("vol")))
		act.members = append(act.members, m.ID)
	}
}

const arrayMembers = 2

// gp3 floors: a volume gets at least these, whatever was asked for.
const (
	floorIOPS = 3000
	floorTput = 125
)

// member is member i of an array built to want: its share of the size and
// performance, raised to the cloud's floors.
func member(want perf, i int, volume, actionID, instance, id string) wire.CloudVolume {
	return wire.CloudVolume{ID: id, SizeGiB: split(want.size, arrayMembers, i), Type: "gp3",
		IOPS: max(floorIOPS, split(want.iops, arrayMembers, i)), Throughput: max(floorTput, split(want.tput, arrayMembers, i)), AttachedTo: instance,
		Tags: map[string]string{"platform:managed-by": "platform", "platform:source": volume, "platform:array": actionID}}
}

func ceilDiv(a, b int) int { return (a + b - 1) / b }

// switchTo makes act's members the volume's array.
func (as *Agents) switchTo(act *action) {
	arr := &array{id: act.id, members: act.members, changed: as.e.now}
	arr.iops, arr.tput = act.want.iops, act.want.tput
	for _, id := range act.members {
		if v := as.e.cloud.vols[id]; v != nil {
			arr.size += v.SizeGiB
		}
	}
	if old := as.arrays[act.volume]; old != nil {
		as.prev[act.volume] = old
	}
	as.arrays[act.volume] = arr
	if _, ok := as.asks[act.volume]; !ok {
		as.asks[act.volume] = arr.perf
	}
}

// stepResize builds a new array, switches the volume to it, and deletes
// the old array's members a little later.
func (as *Agents) stepResize(act *action) {
	e := as.e
	e.after(resizeStep+e.rng.Int64N(int64(10*time.Second)), func() {
		a := act.agent
		act.progress += 25 + e.rng.IntN(11)
		if act.members == nil {
			as.build(act)
		}
		if act.progress < 100 {
			as.report(a, act, act.id, act.volume, "running", "")
			as.stepResize(act)
			return
		}
		act.progress = 100
		act.state = "succeeded"
		a.busy = nil
		old := as.arrays[act.volume]
		as.switchTo(act)
		as.resizes++
		for _, id := range old.members {
			as.retired[id] = act.volume
		}
		e.after(retireAfter+e.rng.Int64N(retireJitter), func() {
			for _, id := range old.members {
				e.cloud.deleteVolume(id)
				delete(as.retired, id)
			}
		})
		as.report(a, act, act.id, act.volume, "succeeded", "")
	})
}

func (as *Agents) step(act *action, src *cvol) {
	e := as.e
	e.after(actionStep+e.rng.Int64N(int64(10*time.Second)), func() {
		a := act.agent
		act.progress += 15 + e.rng.IntN(11)
		if act.progress >= 10 && act.members == nil {
			as.build(act)
		}
		if act.progress >= 60 && !act.srcDeleted {
			act.srcDeleted = true
			e.cloud.deleteVolume(src.ID)
		}
		if act.progress >= 100 {
			act.progress = 100
			act.state = "succeeded"
			a.busy = nil
			a.managed[act.volume] = true
			as.switchTo(act)
			as.report(a, act, act.id, act.volume, "succeeded", "")
			return
		}
		as.report(a, act, act.id, act.volume, "running", "")
		as.step(act, src)
	})
}

// replacing reports whether the agent has taken over the volume: an action
// that is running or has succeeded.
func (as *Agents) replacing(volume string) (*action, bool) {
	act := as.actions[volume]
	return act, act != nil
}
