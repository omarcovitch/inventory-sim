// Package discovery keeps the inventory in step with the cloud.
//
// Every 10 minutes, for each account, it lists every volume in every
// region the account uses, writes a record for each one, and then marks
// deleted the records of volumes it did not see. Last, it brings each
// managed volume's totals in step with its array.
//
// Between runs, it refreshes one managed volume's array when the status
// writer asks: it lists the volume's members, writes their records, and
// brings the volume's totals in step.
package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// Discovery is one replica.
type Discovery struct {
	volumes     *store.Collection[model.Volume]
	connections *store.Collection[model.Connection]
}

// New returns a replica.
func New() rt.Runner {
	return &Discovery{
		volumes:     store.Open[model.Volume](model.Volumes),
		connections: store.Open[model.Connection](model.Connections),
	}
}

// Run takes discovery jobs, and refresh requests, until the simulation ends.
func (d *Discovery) Run(ctx context.Context) error {
	rt.Go(ctx, "refresh", d.refreshes)
	for {
		msgs, err := queue.Receive(ctx, model.DiscoveryJobs, 1, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		for _, m := range msgs {
			var job model.Job
			if err := json.Unmarshal(m.Body, &job); err != nil {
				rt.Log(ctx).Error("bad job", "err", err)
				_ = queue.Delete(ctx, model.DiscoveryJobs, m.Receipt)
				continue
			}
			if err := d.discover(ctx, job.Account, scope{}); err != nil {
				// Leave the job: it comes back after the visibility timeout.
				rt.Log(ctx).Error("discovery failed", "account", job.Account, "err", err)
				continue
			}
			if err := queue.Delete(ctx, model.DiscoveryJobs, m.Receipt); err != nil {
				rt.Log(ctx).Warn("delete job failed", "err", err)
			}
		}
	}
}

// refreshes takes refresh requests until the simulation ends.
func (d *Discovery) refreshes(ctx context.Context) {
	for {
		msgs, err := queue.Receive(ctx, model.DiscoveryRefresh, 10, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		for _, m := range msgs {
			var r model.Refresh
			if err := json.Unmarshal(m.Body, &r); err != nil {
				rt.Log(ctx).Error("bad refresh", "err", err)
				_ = queue.Delete(ctx, model.DiscoveryRefresh, m.Receipt)
				continue
			}
			if err := d.discover(ctx, r.Account, scope{region: r.Region, source: r.VolumeID}); err != nil {
				rt.Log(ctx).Error("refresh failed", "account", r.Account, "volume", r.VolumeID, "err", err)
				continue
			}
			if err := queue.Delete(ctx, model.DiscoveryRefresh, m.Receipt); err != nil {
				rt.Log(ctx).Warn("delete refresh failed", "err", err)
			}
		}
	}
}

// scope narrows a run to one managed volume's array. The zero scope is the
// whole account.
type scope struct {
	region string // only this region
	source string // only the members of this managed volume
}

type sweepRecord struct {
	ID     string
	Region string
	Status model.Status
	Rev    int64

	CreatedAt time.Time

	Hash string // of the fields discovery last wrote, to skip unchanged writes
}

// newRecordGrace is how long a new record is safe from the sweep: cloud
// listings lag, so a volume just created may not be listed yet.
const newRecordGrace = 5 * time.Minute

type arrayKey struct{ source, array string }

type arrayTotals struct {
	members, size int
}

func (d *Discovery) discover(ctx context.Context, account string, sc scope) error {
	start := rt.Now(ctx)
	log := rt.Log(ctx).With("account", account)
	if sc.source != "" {
		log = log.With("refresh", sc.source)
	}
	log.Info("discovery started")

	regions := []string{sc.region}
	if sc.region == "" {
		var err error
		if regions, err = cloud.Regions(ctx, account); err != nil {
			return err
		}
	}
	var baseline []sweepRecord
	if sc.source == "" {
		var err error
		baseline, err = d.sweepSnapshot(ctx, account)
		if err != nil {
			return err
		}
	}
	connected := map[string]bool(nil)
	if sc.source == "" {
		var err error
		connected, err = d.connectedInstances(ctx, account)
		if err != nil {
			return err
		}
	}
	known := make(map[string]sweepRecord, len(baseline))
	for _, rec := range baseline {
		known[rec.ID] = rec
	}
	var scanned []string
	seenIDs := make(map[string]bool)
	observed := make(map[string]map[arrayKey]arrayTotals)
	seen := 0
	var scanErr error
	for _, region := range regions {
		n, regionIDs, regionTotals, err := d.scanRegion(ctx, account, region, sc.source, connected, known)
		if err != nil {
			if errors.Is(err, cloud.ErrUnauthorized) {
				continue // inaccessible regions are not eligible for a deletion sweep
			}
			log.Warn("region scan failed", "region", region, "err", err)
			scanErr = errors.Join(scanErr, err)
			continue
		}
		seen += n
		for _, id := range regionIDs {
			seenIDs[id] = true
		}
		observed[region] = regionTotals
		scanned = append(scanned, region)
	}
	if scanErr != nil {
		// Do not sweep after an incomplete listing. The job will be retried,
		// and records from the failed region remain intact.
		return scanErr
	}
	deleted := 0
	if sc.source == "" { // a refresh saw one array, not the region
		var err error
		if deleted, err = d.sweep(ctx, account, start, scanned, baseline, seenIDs); err != nil {
			return err
		}
	}
	updated, err := d.totals(ctx, account, sc.source, observed)
	if err != nil {
		return err
	}
	log.Info("discovery done", "volumes", seen, "deleted", deleted, "totals", updated, "took", rt.Now(ctx).Sub(start))
	return nil
}

// scanRegion records every volume in one region, or only the members of
// source. It returns how many it saw.
func (d *Discovery) scanRegion(ctx context.Context, account, region, source string, connected map[string]bool, known map[string]sweepRecord) (int, []string, map[arrayKey]arrayTotals, error) {
	seen := 0
	seenIDs := make([]string, 0)
	observed := make(map[arrayKey]arrayTotals)
	token := ""
	var writes []store.Op
	for {
		var vols []cloud.Volume
		var next string
		err := retry(ctx, func() error {
			var err error
			if source != "" {
				vols, next, err = cloud.DescribeVolumesByTags(ctx, account, region, map[string]string{cloud.TagSource: source}, cloud.Page{MaxResults: cloud.MaxResults, NextToken: token})
			} else {
				vols, next, err = cloud.DescribeVolumes(ctx, account, region, nil, cloud.Page{MaxResults: cloud.MaxResults, NextToken: token})
			}
			return err
		})
		if errors.Is(err, cloud.ErrUnauthorized) {
			return 0, nil, nil, cloud.ErrUnauthorized
		}
		if err != nil {
			return seen, nil, nil, err
		}
		instanceTypes, err := d.instanceTypes(ctx, account, region, vols)
		if err != nil {
			return seen, nil, nil, err
		}
		for _, v := range vols {
			seenIDs = append(seenIDs, v.ID)
			if sourceID := v.Tags[cloud.TagSource]; sourceID != "" {
				key := arrayKey{source: sourceID, array: v.Tags[cloud.TagArray]}
				total := observed[key]
				total.members++
				total.size += v.SizeGiB
				observed[key] = total
			}
			// As connections does on a disconnect: a volume its agent reported
			// on lately stays monitored, so a reconnect does not flap it.
			recent := false
			if known[v.ID].Status == model.StatusMonitored && v.AttachedTo != "" && !connected[v.AttachedTo] {
				rec, _, err := d.volumes.Get(ctx, account, v.ID, "last_utilization_at")
				if err != nil {
					return seen, nil, nil, err
				}
				recent = rt.Now(ctx).Sub(rec.LastUtilizationAt) < 2*time.Minute
			}
			if v.Tags[cloud.TagSource] != "" && known[v.ID].Status == model.StatusDeleted {
				if err := d.restoreMember(ctx, account, v); err != nil {
					return seen, nil, nil, err
				}
			}
			if op, changed := d.recordOp(account, v, instanceTypes[v.AttachedTo], connected[v.AttachedTo] || recent, known); changed {
				writes = append(writes, op)
			}
			seen++
			if len(writes) == store.MaxBulkOps {
				if _, err := d.writeBatch(ctx, writes); err != nil {
					return seen, nil, nil, err
				}
				writes = writes[:0]
			}
		}
		if next == "" {
			if len(writes) != 0 {
				if _, err := d.writeBatch(ctx, writes); err != nil {
					return seen, nil, nil, err
				}
			}
			return seen, seenIDs, observed, nil
		}
		token = next
	}
}

// instanceTypes describes only attached instances, in batches of the cloud
// API's maximum ID count.
func (d *Discovery) instanceTypes(ctx context.Context, account, region string, vols []cloud.Volume) (map[string]string, error) {
	ids := make([]string, 0)
	seen := make(map[string]bool)
	for _, v := range vols {
		if v.AttachedTo != "" && !seen[v.AttachedTo] {
			seen[v.AttachedTo] = true
			ids = append(ids, v.AttachedTo)
		}
	}
	out := make(map[string]string, len(ids))
	for len(ids) > 0 {
		n := min(len(ids), cloud.MaxIDs)
		batch := append([]string(nil), ids[:n]...)
		ids = ids[n:]
		page := cloud.Page{MaxResults: cloud.MaxResults}
		for {
			var insts []cloud.Instance
			var next string
			err := retry(ctx, func() error {
				var err error
				insts, next, err = cloud.DescribeInstances(ctx, account, region, batch, page)
				return err
			})
			if err != nil {
				return nil, err
			}
			for _, inst := range insts {
				out[inst.ID] = inst.Type
			}
			if next == "" {
				break
			}
			page.NextToken = next
		}
	}
	return out, nil
}

// connectedInstances loads the account's connection keys, replacing a
// connection lookup for every attached volume.
func (d *Discovery) connectedInstances(ctx context.Context, account string) (map[string]bool, error) {
	out := make(map[string]bool)
	after := ""
	for {
		conns, next, err := d.connections.Find(ctx, store.Query{
			Where: []store.Cond{store.Eq("account", account)}, Fields: []string{"id", "closed"}, Limit: 1000, After: after,
		})
		if err != nil {
			return nil, err
		}
		for _, conn := range conns {
			if !conn.Closed {
				out[conn.Instance] = true
			}
		}
		if next == "" {
			return out, nil
		}
		after = next
	}
}

// recordOp updates only discovery-owned fields. Conditions preserve statuses
// owned by the action flow, while partial updates preserve utilization
// written concurrently by the collector.
func (d *Discovery) recordOp(account string, v cloud.Volume, instanceType string, connected bool, known map[string]sweepRecord) (store.Op, bool) {
	set := store.Fields{
		"region": v.Region, "size_gib": v.SizeGiB, "type": v.Type, "iops": v.IOPS,
		"throughput": v.Throughput, "attached_to": v.AttachedTo, "instance_type": instanceType,
	}
	status := model.StatusUnmonitored
	if v.Tags[cloud.TagSource] != "" {
		set["source_id"] = v.Tags[cloud.TagSource]
		set["array_id"] = v.Tags[cloud.TagArray]
		status = model.StatusMember
	} else if v.AttachedTo == "" {
		status = model.StatusDetached
	} else if connected {
		status = model.StatusMonitored
	}
	set["status"] = status
	hash := fingerprint(v, instanceType)
	set["discovery_hash"] = hash
	// An unchanged record is not written: a write bumps updated_at, and the
	// billing export bills the record again.
	if old, ok := known[v.ID]; ok {
		kept := old.Status == model.StatusMigrating || old.Status == model.StatusManaged // the action flow's
		member := status == model.StatusMember
		if (!member && kept) || (member && old.Status == model.StatusDeleted) {
			return store.Op{}, false
		}
		if old.Status == status && old.Hash == hash {
			return store.Op{}, false
		}
	}
	if status == model.StatusMember {
		// A recently deleted cloud member may still appear in an eventually
		// consistent listing. Do not resurrect a member retired by an action.
		return store.UpdateOp(account, v.ID, store.Update{
			Set: set, Upsert: true, If: []store.Cond{store.NotIn("status", model.StatusDeleted)},
		}), true
	}
	return store.UpdateOp(account, v.ID, store.Update{
		Set: set, Upsert: true,
		If: []store.Cond{store.NotIn("status", model.StatusMigrating, model.StatusManaged)},
	}), true
}

// restoreMember undoes a wrong deletion: a listed member marked deleted that
// belongs to its volume's current array. A retired member, still listed for a
// while, belongs to an older array and stays deleted.
func (d *Discovery) restoreMember(ctx context.Context, account string, v cloud.Volume) error {
	parent, found, err := d.volumes.Get(ctx, account, v.Tags[cloud.TagSource], "status", "array_id")
	if err != nil || !found || parent.Status != model.StatusManaged || parent.ArrayID != v.Tags[cloud.TagArray] {
		return err
	}
	_, err = d.volumes.Update(ctx, account, v.ID, store.Update{
		Set: store.Fields{"status": model.StatusMember},
		If:  []store.Cond{store.Eq("status", model.StatusDeleted)},
	})
	return err
}

// fingerprint covers every field discovery writes, except the status.
func fingerprint(v cloud.Volume, instanceType string) string {
	h := fnv.New64a()
	fmt.Fprintf(h, "%q %d %q %d %d %q %q %q %q", v.Region, v.SizeGiB, v.Type, v.IOPS, v.Throughput,
		v.AttachedTo, instanceType, v.Tags[cloud.TagSource], v.Tags[cloud.TagArray])
	return strconv.FormatUint(h.Sum64(), 36)
}

// writeBatch returns how many writes matched their conditions.
func (d *Discovery) writeBatch(ctx context.Context, ops []store.Op) (int, error) {
	results, err := d.volumes.Bulk(ctx, ops)
	if err != nil {
		return 0, err
	}
	matched := 0
	for i, result := range results {
		if result.Err != nil {
			return matched, fmt.Errorf("volume write %d: %w", i, result.Err)
		}
		if result.Matched {
			matched++
		}
	}
	return matched, nil
}

func (d *Discovery) sweepSnapshot(ctx context.Context, account string) ([]sweepRecord, error) {
	var snapshot []sweepRecord
	after := ""
	for {
		recs, next, err := d.volumes.Find(ctx, store.Query{
			Where:  []store.Cond{store.Eq("account", account)},
			Fields: []string{"id", "region", "status", "rev", "created_at", "discovery_hash"}, Limit: 1000, After: after,
		})
		if err != nil {
			return nil, err
		}
		for _, rec := range recs {
			snapshot = append(snapshot, sweepRecord{ID: rec.ID, Region: rec.Region, Status: rec.Status, Rev: rec.Rev, CreatedAt: rec.CreatedAt, Hash: rec.DiscoveryHash})
		}
		if next == "" {
			return snapshot, nil
		}
		after = next
	}
}

// sweep marks baseline records absent from completed cloud listings as
// deleted. Revision conditions protect records changed since the snapshot.
func (d *Discovery) sweep(ctx context.Context, account string, start time.Time, scanned []string, baseline []sweepRecord, seen map[string]bool) (int, error) {
	inScan := map[string]bool{}
	for _, r := range scanned {
		inScan[r] = true
	}
	deleted := 0
	var ops []store.Op
	for _, rec := range baseline {
		if !inScan[rec.Region] || seen[rec.ID] {
			continue
		}
		if start.Sub(rec.CreatedAt) < newRecordGrace {
			continue
		}
		switch rec.Status {
		case model.StatusDeleted, model.StatusMigrating, model.StatusManaged:
			continue // managed parents have no cloud volume by design
		}
		ops = append(ops, store.UpdateOp(account, rec.ID, store.Update{
			Set: store.Fields{"status": model.StatusDeleted},
			If: []store.Cond{
				store.Eq("rev", rec.Rev),
				store.NotIn("status", model.StatusDeleted, model.StatusMigrating, model.StatusManaged),
			},
		}))
		if len(ops) == store.MaxBulkOps {
			n, err := d.writeBatch(ctx, ops)
			deleted += n
			if err != nil {
				return deleted, err
			}
			ops = ops[:0]
		}
	}
	if len(ops) != 0 {
		n, err := d.writeBatch(ctx, ops)
		deleted += n
		if err != nil {
			return deleted, err
		}
	}
	return deleted, nil
}

// totals sets each managed volume's size to the sum over its members: every
// managed volume's, or only source's. IOPS and throughput stay as the status
// writer recorded them from the agent's report: the members' cloud figures can
// add up to more than the array's, and copying them back would make every
// resize ask for more.
func (d *Discovery) totals(ctx context.Context, account, source string, observed map[string]map[arrayKey]arrayTotals) (int, error) {
	where := []store.Cond{store.Eq("account", account), store.Eq("status", model.StatusManaged)}
	if source != "" {
		where = append(where, store.Eq("id", source))
	}
	updated := 0
	after := ""
	for {
		vols, next, err := d.volumes.Find(ctx, store.Query{
			Where: where, Fields: []string{"id", "region", "array_id", "members", "size_gib"},
			Limit: 1000, After: after,
		})
		if err != nil {
			return updated, err
		}
		for _, vol := range vols {
			total := observed[vol.Region][arrayKey{source: vol.ID, array: vol.ArrayID}]
			if total.members != vol.Members {
				continue // avoid replacing totals from an incomplete cloud listing
			}
			if total.size == 0 || total.size == vol.SizeGiB {
				continue
			}
			// Conditioned on the array, not rev: the utilization collector
			// bumps rev every minute without touching the totals.
			res, err := d.volumes.Update(ctx, account, vol.ID, store.Update{
				Set: store.Fields{"size_gib": total.size},
				If: []store.Cond{
					store.Eq("status", model.StatusManaged),
					store.Eq("array_id", vol.ArrayID),
				},
			})
			if err != nil {
				return updated, err
			}
			if !res.Matched {
				rt.Log(ctx).Warn("managed totals update skipped", "account", account, "volume", vol.ID, "array", vol.ArrayID)
				continue
			}
			updated++
		}
		if next == "" {
			return updated, nil
		}
		after = next
	}
}

// retry retries throttled and failed cloud calls a few times.
func retry(ctx context.Context, fn func() error) error {
	wait := 500 * time.Millisecond
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		err = fn()
		if !errors.Is(err, cloud.ErrThrottled) && !errors.Is(err, cloud.ErrUnavailable) {
			return err
		}
		if err := rt.Sleep(ctx, wait); err != nil {
			return err
		}
		wait *= 2
	}
	return err
}
