package sim

import (
	"fmt"
	"math"
	"sort"
	"time"

	"inventory/infra/wire"
)

const (
	cloudNet         = 80_000_000 // a call's round trip, ns
	cloudPerItem     = 300_000    // per item listed, ns
	bucketRate       = 20.0
	bucketCap        = 40.0
	burstRate        = 17.0
	burstLen         = int64(40 * time.Second)
	burstEverySecond = 1.0 / 400
)

type cvol struct {
	wire.CloudVolume
	account   string
	visibleAt int64
	deletedAt int64
	goneAt    int64
}

func (v *cvol) alive() bool { return v.deletedAt == 0 }

func (v *cvol) listed(now int64) bool {
	return v.visibleAt <= now && (v.deletedAt == 0 || now < v.goneAt)
}

type cinst struct {
	wire.CloudInstance
	account string
	agent   bool
}

type bucket struct {
	tokens float64
	last   int64
}

func (b *bucket) refill(now int64) {
	b.tokens = math.Min(bucketCap, b.tokens+float64(now-b.last)/1e9*bucketRate)
	b.last = now
}

type cregion struct {
	name         string
	unauthorized bool
	vols         map[string]*cvol
	volIDs       []string
	insts        map[string]*cinst
	instIDs      []string
	bucket       bucket
	burstUntil   int64
	outageUntil  int64                      // cloud.errors: every call fails until then
	att          map[string]map[string]bool // instance to attached volume ids
	weight       float64
}

type cacct struct {
	id           string
	regions      []*cregion
	byName       map[string]*cregion
	customerBase float64
	bursts       bool
	vids         []string
	spec         acctSpec
}

// Cloud is the customers' cloud: the truth discovery tries to mirror.
type Cloud struct {
	e     *Engine
	accts map[string]*cacct
	order []string
	vols  map[string]*cvol
	insts map[string]*cinst
	types map[string]wire.InstanceType
	// listings is each replica's latest volume listing of each region, for
	// the oracle to tell why a delete was wrong.
	listings map[listKey]*listing
}

type listKey struct {
	si              *svcInst
	account, region string
}

type listing struct {
	start    int64 // the latest listing of every volume began; 0: none yet
	complete bool
	failing  bool // the latest call in the region failed
}

func newCloud(e *Engine) *Cloud {
	c := &Cloud{e: e, accts: map[string]*cacct{}, vols: map[string]*cvol{}, insts: map[string]*cinst{}, types: map[string]wire.InstanceType{},
		listings: map[listKey]*listing{}}
	for _, t := range instanceCatalog {
		c.types[t.Name] = t
	}
	return c
}

var instanceCatalog = []wire.InstanceType{
	{Name: "t3.medium", VCPUs: 2, MemoryMiB: 4096, MaxVolumes: 28},
	{Name: "t3.large", VCPUs: 2, MemoryMiB: 8192, MaxVolumes: 28},
	{Name: "t3.xlarge", VCPUs: 4, MemoryMiB: 16384, MaxVolumes: 28},
	{Name: "m5.large", VCPUs: 2, MemoryMiB: 8192, MaxVolumes: 28},
	{Name: "m5.xlarge", VCPUs: 4, MemoryMiB: 16384, MaxVolumes: 28},
	{Name: "m5.2xlarge", VCPUs: 8, MemoryMiB: 32768, MaxVolumes: 28},
	{Name: "m5.4xlarge", VCPUs: 16, MemoryMiB: 65536, MaxVolumes: 28},
	{Name: "m6i.large", VCPUs: 2, MemoryMiB: 8192, MaxVolumes: 28},
	{Name: "m6i.2xlarge", VCPUs: 8, MemoryMiB: 32768, MaxVolumes: 28},
	{Name: "c5.xlarge", VCPUs: 4, MemoryMiB: 8192, MaxVolumes: 28},
	{Name: "c5.4xlarge", VCPUs: 16, MemoryMiB: 32768, MaxVolumes: 28},
	{Name: "c6i.2xlarge", VCPUs: 8, MemoryMiB: 16384, MaxVolumes: 28},
	{Name: "r5.xlarge", VCPUs: 4, MemoryMiB: 32768, MaxVolumes: 28},
	{Name: "r5.4xlarge", VCPUs: 16, MemoryMiB: 131072, MaxVolumes: 28},
	{Name: "r6i.2xlarge", VCPUs: 8, MemoryMiB: 65536, MaxVolumes: 28},
	{Name: "i3.2xlarge", VCPUs: 8, MemoryMiB: 62464, MaxVolumes: 28},
	{Name: "x2idn.16xlarge", VCPUs: 64, MemoryMiB: 1048576, MaxVolumes: 31},
}

func insertSorted(ids []string, id string) []string {
	i := sort.SearchStrings(ids, id)
	ids = append(ids, "")
	copy(ids[i+1:], ids[i:])
	ids[i] = id
	return ids
}

func (c *Cloud) lag() int64 {
	if c.e.cfg.Faults.CloudLag <= 0 {
		return 0
	}
	return c.e.rng.Int64N(int64(c.e.cfg.Faults.CloudLag))
}

func (c *Cloud) addVolume(acct, region string, v wire.CloudVolume, visibleAt int64) *cvol {
	r := c.accts[acct].byName[region]
	cv := &cvol{CloudVolume: v, account: acct, visibleAt: visibleAt}
	cv.Region = region
	r.vols[v.ID] = cv
	r.volIDs = insertSorted(r.volIDs, v.ID)
	c.vols[v.ID] = cv
	if v.AttachedTo != "" {
		c.setAttached(cv, v.AttachedTo)
	}
	c.accts[acct].vids = append(c.accts[acct].vids, v.ID)
	return cv
}

func (c *Cloud) region(v *cvol) *cregion { return c.accts[v.account].byName[v.Region] }

// setAttached attaches v to inst, or detaches it when inst is empty.
func (c *Cloud) setAttached(v *cvol, inst string) {
	r := c.region(v)
	if old := v.AttachedTo; old != "" && r.att[old] != nil {
		delete(r.att[old], v.ID)
	}
	v.AttachedTo = inst
	if inst != "" {
		if r.att[inst] == nil {
			r.att[inst] = map[string]bool{}
		}
		r.att[inst][v.ID] = true
	}
}

func (c *Cloud) attachedTo(r *cregion, inst string) []string {
	out := make([]string, 0, len(r.att[inst]))
	for id := range r.att[inst] {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// createVolume creates a volume now; listings show it after a lag.
func (c *Cloud) createVolume(acct, region string, v wire.CloudVolume) *cvol {
	v.CreateTime = c.e.now
	return c.addVolume(acct, region, v, c.e.now+c.lag())
}

// deleteVolume deletes a volume now; listings may show it a while longer.
func (c *Cloud) deleteVolume(id string) {
	v := c.vols[id]
	if v == nil || !v.alive() {
		return
	}
	v.deletedAt = c.e.now
	v.goneAt = c.e.now + c.lag()
	c.setAttached(v, "")
}

func (c *Cloud) alive(id string) bool {
	v := c.vols[id]
	return v != nil && v.alive()
}

func (c *Cloud) newID(prefix string) string {
	return fmt.Sprintf("%s-%017x", prefix, c.e.rng.Uint64()&0xfffffffffffffff)
}

// customer spends the account's API budget the way its own tooling does.
func (c *Cloud) startCustomers() {
	for _, id := range c.order {
		a := c.accts[id]
		for _, r := range a.regions {
			r := r
			var tick func()
			tick = func() {
				load := c.e.cfg.Faults.CloudCustomerLoad
				if !c.e.faultsOn() {
					load = math.Min(load, 1)
				}
				use := a.customerBase * load * (0.5 + c.e.rng.Float64())
				if a.bursts {
					if r.burstUntil < c.e.now && c.e.rng.Float64() < burstEverySecond*load {
						r.burstUntil = c.e.now + burstLen
					}
					if r.burstUntil >= c.e.now {
						use += burstRate
					}
				}
				r.bucket.refill(c.e.now)
				r.bucket.tokens = math.Max(0, r.bucket.tokens-use)
				// About one outage per region per hour, of 1 to 4 minutes.
				if f := c.e.cfg.Faults.CloudUnavailable; f > 0 && r.outageUntil < c.e.now && c.e.rng.Float64() < f/18 {
					r.outageUntil = c.e.now + int64(time.Minute) + c.e.rng.Int64N(int64(3*time.Minute))
				}
				c.e.after(int64(time.Second), tick)
			}
			c.e.after(c.e.rng.Int64N(int64(time.Second)), tick)
		}
	}
}

func (c *Cloud) submit(g *gor, op string, a *wire.CloudArgs) {
	e := c.e
	svc := g.svc.name
	e.meter.cloudCall(svc, op)
	e.after(cloudNet/2+e.rng.Int64N(cloudNet/2), func() {
		rep, items := c.apply(svc, op, a)
		c.noteListing(g, op, a, rep)
		e.resumeAt(e.now+cloudNet/2+int64(items)*cloudPerItem, g, rep)
	})
}

// noteListing follows a replica's view of a region: a volume listing
// starts with a call without a token and completes with a last page, and a
// failed call leaves the view incomplete until a call succeeds again.
func (c *Cloud) noteListing(g *gor, op string, a *wire.CloudArgs, rep *wire.Reply) {
	if op != "cloud.volumes" && op != "cloud.instances" {
		return
	}
	si := g.svc
	k := listKey{si, a.Account, a.Region}
	l := c.listings[k]
	if l == nil {
		l = &listing{}
		c.listings[k] = l
	}
	if rep.Err != nil {
		l.failing = true
		return
	}
	l.failing = false
	if op != "cloud.volumes" {
		return
	}
	rk := a.Account + "|" + a.Region
	if g.work != nil {
		if _, ok := g.work.first[rk]; !ok {
			g.work.first[rk] = c.e.now
		}
	}
	if len(a.IDs) > 0 || len(a.Tags) > 0 {
		if g.work != nil {
			g.work.partial[rk] = true
		}
		return
	}
	if a.NextToken == "" {
		l.start, l.complete = c.e.now, false
	}
	if rep.Cloud != nil && rep.Cloud.NextToken == "" {
		l.complete = true
		if g.work != nil {
			g.work.full[rk] = true
		}
		rules.listedRegion(c.e.check, si, a.Account, a.Region, l.start)
	}
}

func (c *Cloud) apply(svc, op string, a *wire.CloudArgs) (*wire.Reply, int) {
	e := c.e
	acct := c.accts[a.Account]
	if acct == nil {
		return errReply(wire.ErrCodeInvalid, "unknown account "+a.Account), 0
	}
	if op == "cloud.regions" {
		out := make([]string, 0, len(acct.regions))
		for _, r := range acct.regions {
			out = append(out, r.name)
		}
		return &wire.Reply{Cloud: &wire.CloudReply{Regions: out}}, 0
	}
	r := acct.byName[a.Region]
	if r == nil {
		return errReply(wire.ErrCodeInvalid, "unknown region "+a.Region), 0
	}
	r.bucket.refill(e.now)
	if r.bucket.tokens < 1 {
		e.meter.throttled(svc)
		return errReply(wire.ErrCodeThrottled, "rate exceeded"), 0
	}
	r.bucket.tokens--
	if e.now < r.outageUntil || e.chance(e.cfg.Faults.CloudUnavailable) {
		return errReply(wire.ErrCodeUnavailable, "service unavailable"), 0
	}
	if r.unauthorized {
		return errReply(wire.ErrCodeUnauthorized, "you are not authorized to perform this operation"), 0
	}
	max := a.MaxResults
	if max == 0 {
		max = 100
	}
	if max < 5 || max > 1000 || len(a.IDs) > 1000 {
		return errReply(wire.ErrCodeInvalid, "MaxResults must be 5 to 1000, and at most 1000 ids"), 0
	}
	if len(a.Tags) > 0 && len(a.IDs) > 0 {
		return errReply(wire.ErrCodeInvalid, "filter by ids or by tags, not both"), 0
	}
	now := e.now
	switch op {
	case "cloud.volumes":
		var out []wire.CloudVolume
		next := ""
		if len(a.IDs) > 0 {
			for _, id := range a.IDs {
				if v := r.vols[id]; v != nil && v.listed(now) {
					out = append(out, c.describe(v))
				}
			}
		} else {
			ids := r.volIDs
			i := 0
			if a.NextToken != "" {
				i = sort.Search(len(ids), func(j int) bool { return ids[j] > a.NextToken })
			}
			// A filter is applied to each page after it is read: the page
			// can come back short, or empty, with a token.
			read := 0
			for ; i < len(ids); i++ {
				v := r.vols[ids[i]]
				if !v.listed(now) {
					continue
				}
				read++
				if hasTags(v, a.Tags) {
					out = append(out, c.describe(v))
				}
				if read == max {
					next = ids[i]
					break
				}
			}
			return &wire.Reply{Cloud: &wire.CloudReply{Volumes: out, NextToken: next}}, read
		}
		return &wire.Reply{Cloud: &wire.CloudReply{Volumes: out, NextToken: next}}, len(out)
	case "cloud.instances":
		var out []wire.CloudInstance
		next := ""
		if len(a.IDs) > 0 {
			for _, id := range a.IDs {
				if in := r.insts[id]; in != nil {
					out = append(out, in.CloudInstance)
				}
			}
		} else {
			ids := r.instIDs
			i := 0
			if a.NextToken != "" {
				i = sort.Search(len(ids), func(j int) bool { return ids[j] > a.NextToken })
			}
			for ; i < len(ids); i++ {
				out = append(out, r.insts[ids[i]].CloudInstance)
				if len(out) == max {
					next = ids[i]
					break
				}
			}
		}
		return &wire.Reply{Cloud: &wire.CloudReply{Instances: out, NextToken: next}}, len(out)
	case "cloud.instancetypes":
		if len(a.Types) > 100 {
			return errReply(wire.ErrCodeInvalid, "at most 100 instance types"), 0
		}
		var out []wire.InstanceType
		for _, t := range a.Types {
			if it, ok := c.types[t]; ok {
				out = append(out, it)
			}
		}
		return &wire.Reply{Cloud: &wire.CloudReply{Types: out}}, len(out)
	}
	return errReply(wire.ErrCodeInvalid, "unknown cloud call "+op), 0
}

func hasTags(v *cvol, tags map[string]string) bool {
	for k, t := range tags {
		if v.Tags[k] != t {
			return false
		}
	}
	return true
}

func (c *Cloud) describe(v *cvol) wire.CloudVolume {
	out := v.CloudVolume
	switch {
	case !v.alive():
		out.State = "deleting"
		out.AttachedTo = ""
	case v.AttachedTo != "":
		out.State = "in-use"
	default:
		out.State = "available"
	}
	tags := make(map[string]string, len(v.Tags))
	for k, t := range v.Tags {
		tags[k] = t
	}
	out.Tags = tags
	return out
}
