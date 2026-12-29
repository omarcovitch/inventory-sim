package sim

import (
	"encoding/json"
	"math"
	"time"

	"inventory/infra/wire"
)

type acctSpec struct {
	id           string
	regions      []string
	weights      []float64
	unauthorized []string
	volumes      int
	instances    int
	customerBase float64
	bursts       bool
	agentFrac    float64
	managedFrac  float64
	maxPerRun    int
	// customer changes per minute
	creates, deletes, detaches, attaches float64
}

var allRegions = []string{"us-east-1", "eu-west-1", "us-west-2", "eu-central-1", "ap-southeast-1", "us-east-2",
	"ap-northeast-1", "eu-west-2", "ap-south-1", "ca-central-1", "ap-southeast-2", "eu-north-1", "us-west-1",
	"sa-east-1", "eu-west-3", "ap-northeast-2", "me-central-1"}

var bigWeights = []float64{0.24, 0.13, 0.11, 0.08, 0.07, 0.06, 0.05, 0.05, 0.04, 0.03, 0.03, 0.025, 0.02, 0.015, 0.01, 0.01, 0.005}

func worldSpecs(name string) []acctSpec {
	small := []acctSpec{
		{id: "acct-alpha", regions: []string{"us-east-1", "eu-west-1"}, weights: []float64{0.7, 0.3},
			volumes: 400, instances: 150, customerBase: 2, agentFrac: 0.8, managedFrac: 0.05, maxPerRun: 3,
			creates: 0.4, deletes: 0.3, detaches: 0.15, attaches: 0.1},
		{id: "acct-beta", regions: []string{"us-east-1", "us-west-2", "ap-south-1", "me-central-1"}, weights: []float64{0.5, 0.3, 0.2, 0},
			unauthorized: []string{"me-central-1"},
			volumes:      900, instances: 320, customerBase: 3, agentFrac: 0.75, managedFrac: 0.04, maxPerRun: 4,
			creates: 0.8, deletes: 0.6, detaches: 0.3, attaches: 0.2},
	}
	if name == "small" {
		return small
	}
	big := acctSpec{id: "acct-big", regions: allRegions, weights: bigWeights,
		volumes: 30000, instances: 9000, customerBase: 6, bursts: true, agentFrac: 0.75, managedFrac: 0.03, maxPerRun: 10,
		creates: 10, deletes: 8, detaches: 3, attaches: 2}
	return append(small, big)
}

var volTypes = []struct {
	name       string
	weight     float64
	iops, tput int
}{
	{"gp3", 0.6, 3000, 125}, {"gp2", 0.25, 0, 0}, {"io1", 0.05, 4000, 0}, {"io2", 0.03, 6000, 0},
	{"st1", 0.04, 0, 0}, {"sc1", 0.03, 0, 0},
}

func (e *Engine) pickWeighted(ws []float64) int {
	x := e.rng.Float64()
	for i, w := range ws {
		if x < w {
			return i
		}
		x -= w
	}
	return 0
}

func (e *Engine) randomVolume(region string, inst string) wire.CloudVolume {
	size := int(math.Exp(4.6 + e.rng.NormFloat64()*1.1))
	size = max(8, min(size, 4000))
	ws := make([]float64, len(volTypes))
	for i, t := range volTypes {
		ws[i] = t.weight
	}
	t := volTypes[e.pickWeighted(ws)]
	iops := t.iops
	if t.name == "gp2" {
		iops = max(100, min(3*size, 16000))
	}
	if t.name == "st1" || t.name == "sc1" {
		size = max(size, 125)
	}
	return wire.CloudVolume{ID: e.cloud.newID("vol"), Region: region, SizeGiB: size, Type: t.name, IOPS: iops, Throughput: t.tput, AttachedTo: inst}
}

func s(v string) wire.Value     { return wire.Value{K: wire.KString, S: v} }
func n(v int) wire.Value        { return wire.Value{K: wire.KInt, I: int64(v)} }
func tm(v int64) wire.Value     { return wire.Value{K: wire.KTime, I: v} }
func b(v bool) wire.Value       { return wire.Value{K: wire.KBool, B: v} }
func ago(d time.Duration) int64 { return int64(d) }

func volumeDoc(acct string, v wire.CloudVolume, instType, status string) wire.Doc {
	d := wire.Doc{"account": s(acct), "id": s(v.ID), "region": s(v.Region), "size_gib": n(v.SizeGiB), "type": s(v.Type),
		"iops": n(v.IOPS), "throughput": n(v.Throughput), "status": s(status)}
	if v.AttachedTo != "" {
		d["attached_to"] = s(v.AttachedTo)
		d["instance_type"] = s(instType)
	}
	return d
}

func buildWorld(e *Engine) {
	c := e.cloud
	for _, sp := range worldSpecs(e.cfg.World) {
		a := &cacct{id: sp.id, byName: map[string]*cregion{}, customerBase: sp.customerBase, bursts: sp.bursts, spec: sp}
		c.accts[sp.id] = a
		c.order = append(c.order, sp.id)
		unauth := map[string]bool{}
		for _, r := range sp.unauthorized {
			unauth[r] = true
		}
		for i, name := range sp.regions {
			r := &cregion{name: name, unauthorized: unauth[name], vols: map[string]*cvol{}, insts: map[string]*cinst{},
				att: map[string]map[string]bool{}, weight: sp.weights[i], bucket: bucket{tokens: bucketCap, last: e.now}}
			a.regions = append(a.regions, r)
			a.byName[name] = r
		}
		// instances
		regionInsts := make([][]*cinst, len(sp.regions))
		for i := 0; i < sp.instances; i++ {
			ri := e.pickWeighted(sp.weights)
			r := a.regions[ri]
			if r.unauthorized {
				continue
			}
			t := instanceCatalog[e.rng.IntN(len(instanceCatalog))]
			in := &cinst{CloudInstance: wire.CloudInstance{ID: c.newID("i"), Region: r.name, Type: t.Name, State: "running",
				LaunchTime: e.now - e.rng.Int64N(int64(400*24*time.Hour))}, account: sp.id, agent: e.rng.Float64() < sp.agentFrac}
			r.insts[in.ID] = in
			r.instIDs = insertSorted(r.instIDs, in.ID)
			c.insts[in.ID] = in
			regionInsts[ri] = append(regionInsts[ri], in)
			if in.agent {
				ag := e.agents.add(sp.id, r.name, in.ID)
				e.store.seed("connections", wire.Doc{"account": s(sp.id), "id": s(in.ID), "connection_id": s(ag.connID),
					"connected_at": tm(ag.connectedAt)}, ago(time.Hour))
			}
		}
		// volumes
		for i := 0; i < sp.volumes; i++ {
			ri := e.pickWeighted(sp.weights)
			r := a.regions[ri]
			if r.unauthorized {
				continue
			}
			var in *cinst
			if len(regionInsts[ri]) > 0 && e.rng.Float64() < 0.72 {
				in = regionInsts[ri][e.rng.IntN(len(regionInsts[ri]))]
			}
			inst := ""
			if in != nil {
				inst = in.ID
			}
			v := e.randomVolume(r.name, inst)
			v.CreateTime = e.now - e.rng.Int64N(int64(700*24*time.Hour))
			updatedAgo := ago(time.Minute) + e.rng.Int64N(int64(8*time.Minute))
			if in != nil && in.agent && v.SizeGiB >= 100 && e.rng.Float64() < sp.managedFrac {
				e.seedManaged(sp.id, r, in, v, updatedAgo)
				continue
			}
			c.addVolume(sp.id, r.name, v, v.CreateTime)
			status := "detached"
			itype := ""
			if in != nil {
				itype = in.Type
				status = "unmonitored"
				if in.agent {
					status = "monitored"
				}
			}
			d := volumeDoc(sp.id, v, itype, status)
			if status == "monitored" {
				lu := e.now - e.rng.Int64N(int64(time.Minute))
				d["last_utilization_at"] = tm(lu)
				e.agents.collected[v.ID] = lu
			}
			e.store.seed("volumes", d, updatedAgo)
		}
		e.store.seed("accounts", wire.Doc{"account": s(sp.id), "id": s(sp.id), "auto_optimize": b(true),
			"min_size_gib": n(100), "max_per_run": n(sp.maxPerRun)}, ago(24*time.Hour))
	}
	c.startCustomers()
	e.startCustomerChurn()
}

// seedManaged makes v a volume the platform replaced before the run began.
func (e *Engine) seedManaged(acct string, r *cregion, in *cinst, v wire.CloudVolume, updatedAgo int64) {
	ag := e.agents.byInst[key{acct, in.ID}]
	actionID := e.cloud.newID("act")
	act := &action{id: actionID, volume: v.ID, kind: "optimize", agent: ag, state: "succeeded", progress: 100, srcDeleted: true,
		want: perf{v.SizeGiB, v.IOPS, v.Throughput}}
	for i := 0; i < arrayMembers; i++ {
		m := member(act.want, i, v.ID, actionID, in.ID, e.cloud.newID("vol"))
		m.Region = r.name
		m.CreateTime = e.now - e.rng.Int64N(int64(200*24*time.Hour))
		e.cloud.addVolume(acct, r.name, m, m.CreateTime)
		act.members = append(act.members, m.ID)
		md := volumeDoc(acct, m, in.Type, "member")
		md["source_id"] = s(v.ID)
		md["array_id"] = s(actionID)
		e.store.seed("volumes", md, updatedAgo)
	}
	e.agents.actions[v.ID] = act
	ag.managed[v.ID] = true
	e.agents.switchTo(act)
	arr := e.agents.arrays[v.ID]
	// Some arrays need resizing from the start.
	e.agents.used[v.ID] = float64(arr.size) * (0.25 + 0.65*e.rng.Float64())
	e.agents.growth[v.ID] = -0.2 + 0.8*e.rng.Float64()
	d := volumeDoc(acct, v, in.Type, "managed")
	d["size_gib"], d["iops"], d["throughput"] = n(arr.size), n(arr.iops), n(arr.tput)
	d["array_id"] = s(actionID)
	d["members"] = n(arrayMembers)
	d["used_gib"] = n(int(math.Ceil(e.agents.used[v.ID])))
	d["progress"] = n(100)
	d["action_id"] = s(actionID)
	d["action_at"] = tm(e.now - e.rng.Int64N(int64(90*24*time.Hour)))
	lu := e.now - e.rng.Int64N(int64(time.Minute))
	d["last_utilization_at"] = tm(lu)
	e.agents.collected[v.ID] = lu
	e.store.seed("volumes", d, updatedAgo)
}

type jobMsg struct {
	Account     string    `json:"account"`
	ScheduledAt time.Time `json:"scheduled_at"`
}

const jobEvery = int64(10 * time.Minute)

func (e *Engine) startTimers() {
	for _, acct := range e.cloud.order {
		for _, q := range []string{"discovery-jobs", "optimizer-jobs"} {
			acct, q := acct, q
			var tick func()
			tick = func() {
				if q == "discovery-jobs" || e.faultsOn() {
					body, _ := json.Marshal(jobMsg{Account: acct, ScheduledAt: time.Unix(0, e.now).UTC()})
					e.queues.push(q, body, "", 0)
				}
				next := jobEvery
				if q == "optimizer-jobs" {
					// Optimizer runs drift against discovery's: 5 to 15 minutes apart.
					next = jobEvery/2 + e.rng.Int64N(jobEvery)
				}
				e.after(next, tick)
			}
			e.after(e.rng.Int64N(jobEvery), tick)
		}
	}
}

// startCustomerChurn has each customer create, delete, detach and attach
// volumes as people do.
func (e *Engine) startCustomerChurn() {
	c := e.cloud
	for _, id := range c.order {
		a := c.accts[id]
		kinds := []struct {
			rate float64
			fn   func(*cacct)
		}{{a.spec.creates, e.customerCreate}, {a.spec.deletes, e.customerDelete}, {a.spec.detaches, e.customerDetach}, {a.spec.attaches, e.customerAttach}}
		for _, k := range kinds {
			k := k
			if k.rate <= 0 {
				continue
			}
			var next func()
			next = func() {
				e.after(int64(e.rng.ExpFloat64()/k.rate*float64(time.Minute)), func() {
					if e.faultsOn() {
						k.fn(a)
					}
					next()
				})
			}
			next()
		}
	}
}

func (e *Engine) customerRegion(a *cacct) *cregion {
	ws := make([]float64, len(a.regions))
	for i, r := range a.regions {
		ws[i] = r.weight
	}
	return a.regions[e.pickWeighted(ws)]
}

// pickVolume samples the account's volumes for one that ok accepts.
func (e *Engine) pickVolume(a *cacct, ok func(*cvol) bool) *cvol {
	for try := 0; try < 40 && len(a.vids) > 0; try++ {
		v := e.cloud.vols[a.vids[e.rng.IntN(len(a.vids))]]
		if v == nil || !v.alive() || v.Tags["platform:managed-by"] != "" {
			continue
		}
		if _, busy := e.agents.replacing(v.ID); busy {
			continue
		}
		if ok(v) {
			return v
		}
	}
	return nil
}

func (e *Engine) customerCreate(a *cacct) {
	r := e.customerRegion(a)
	if r.unauthorized {
		return
	}
	inst := ""
	if len(r.instIDs) > 0 && e.rng.Float64() < 0.6 {
		inst = r.instIDs[e.rng.IntN(len(r.instIDs))]
	}
	v := e.randomVolume(r.name, inst)
	e.cloud.createVolume(a.id, r.name, v)
	e.check.customerCreated(v.ID)
}

func (e *Engine) customerDelete(a *cacct) {
	if v := e.pickVolume(a, func(v *cvol) bool { return v.AttachedTo == "" }); v != nil {
		e.cloud.deleteVolume(v.ID)
		e.check.customerDeleted(v.ID)
	}
}

func (e *Engine) customerDetach(a *cacct) {
	if v := e.pickVolume(a, func(v *cvol) bool { return v.AttachedTo != "" }); v != nil {
		e.cloud.setAttached(v, "")
	}
}

func (e *Engine) customerAttach(a *cacct) {
	v := e.pickVolume(a, func(v *cvol) bool { return v.AttachedTo == "" })
	if v == nil {
		return
	}
	r := e.cloud.region(v)
	if len(r.instIDs) == 0 {
		return
	}
	e.cloud.setAttached(v, r.instIDs[e.rng.IntN(len(r.instIDs))])
}
