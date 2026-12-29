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
	var scanned []string
	seen := 0
	for _, region := range regions {
		n, err := d.scanRegion(ctx, account, region, sc.source)
		if err != nil {
			log.Warn("region scan failed", "region", region, "err", err)
		}
		seen += n
		scanned = append(scanned, region)
	}
	deleted := 0
	if sc.source == "" { // a refresh saw one array, not the region
		var err error
		if deleted, err = d.sweep(ctx, account, scanned, start); err != nil {
			return err
		}
	}
	updated, err := d.totals(ctx, account, sc.source)
	if err != nil {
		return err
	}
	log.Info("discovery done", "volumes", seen, "deleted", deleted, "totals", updated, "took", rt.Now(ctx).Sub(start))
	return nil
}

// scanRegion records every volume in one region, or only the members of
// source. It returns how many it saw.
func (d *Discovery) scanRegion(ctx context.Context, account, region, source string) (int, error) {
	seen := 0
	token := ""
	for {
		var vols []cloud.Volume
		var next string
		err := retry(ctx, func() error {
			var err error
			if source != "" {
				vols, next, err = cloud.DescribeVolumesByTags(ctx, account, region, map[string]string{cloud.TagSource: source}, cloud.Page{NextToken: token})
			} else {
				vols, next, err = cloud.DescribeVolumes(ctx, account, region, nil, cloud.Page{NextToken: token})
			}
			return err
		})
		if errors.Is(err, cloud.ErrUnauthorized) {
			return 0, nil // the account does not let us into this region
		}
		if err != nil {
			return seen, err
		}
		for _, v := range vols {
			if err := d.record(ctx, account, v); err != nil {
				return seen, err
			}
			seen++
		}
		if next == "" {
			return seen, nil
		}
		token = next
	}
}

// record writes the record of one volume.
func (d *Discovery) record(ctx context.Context, account string, v cloud.Volume) error {
	instanceType := ""
	if v.AttachedTo != "" {
		var insts []cloud.Instance
		err := retry(ctx, func() error {
			var err error
			insts, _, err = cloud.DescribeInstances(ctx, account, v.Region, []string{v.AttachedTo}, cloud.Page{})
			return err
		})
		if err != nil {
			return err
		}
		if len(insts) > 0 {
			instanceType = insts[0].Type
		}
	}

	rec, found, err := d.volumes.Get(ctx, account, v.ID)
	if err != nil {
		return err
	}
	if !found {
		rec = model.Volume{Account: account, ID: v.ID}
	}
	rec.Region = v.Region
	rec.SizeGiB = v.SizeGiB
	rec.Type = v.Type
	rec.IOPS = v.IOPS
	rec.Throughput = v.Throughput
	rec.AttachedTo = v.AttachedTo
	rec.InstanceType = instanceType
	if src := v.Tags[cloud.TagSource]; src != "" {
		rec.SourceID = src
		rec.ArrayID = v.Tags[cloud.TagArray]
	}
	status, err := d.status(ctx, account, rec, v)
	if err != nil {
		return err
	}
	rec.Status = status
	_, err = d.volumes.Put(ctx, rec)
	return err
}

// status decides a volume's status from what the cloud and the store say.
func (d *Discovery) status(ctx context.Context, account string, rec model.Volume, v cloud.Volume) (model.Status, error) {
	switch {
	case v.Tags[cloud.TagSource] != "":
		return model.StatusMember, nil
	case rec.Status == model.StatusMigrating || rec.Status == model.StatusManaged:
		return rec.Status, nil // the platform is working on it: not ours to change
	case v.AttachedTo == "":
		return model.StatusDetached, nil
	}
	_, connected, err := d.connections.Get(ctx, account, v.AttachedTo)
	if err != nil {
		return "", err
	}
	if connected {
		return model.StatusMonitored, nil
	}
	return model.StatusUnmonitored, nil
}

// sweep marks deleted the records, in the scanned regions, that this run
// did not write: their volumes are gone from the cloud.
func (d *Discovery) sweep(ctx context.Context, account string, scanned []string, start time.Time) (int, error) {
	inScan := map[string]bool{}
	for _, r := range scanned {
		inScan[r] = true
	}
	deleted := 0
	after := ""
	for {
		recs, next, err := d.volumes.Find(ctx, store.Query{Where: []store.Cond{store.Eq("account", account)}, Limit: 500, After: after})
		if err != nil {
			return deleted, err
		}
		for _, rec := range recs {
			if !inScan[rec.Region] {
				continue
			}
			switch rec.Status {
			case model.StatusDeleted, model.StatusMigrating, model.StatusManaged:
				continue // a managed volume's cloud volume is gone by design
			}
			if rec.UpdatedAt.Before(start) {
				rec.Status = model.StatusDeleted
				if _, err := d.volumes.Put(ctx, rec); err != nil {
					return deleted, err
				}
				deleted++
			}
		}
		if next == "" {
			return deleted, nil
		}
		after = next
	}
}

// totals sets each managed volume's size, IOPS and throughput to the sums
// over its members: every managed volume's, or only source's.
func (d *Discovery) totals(ctx context.Context, account, source string) (int, error) {
	where := []store.Cond{store.Eq("account", account), store.Eq("status", model.StatusManaged)}
	if source != "" {
		where = append(where, store.Eq("id", source))
	}
	updated := 0
	after := ""
	for {
		vols, next, err := d.volumes.Find(ctx, store.Query{Where: where, Limit: 500, After: after})
		if err != nil {
			return updated, err
		}
		for _, vol := range vols {
			members, _, err := d.volumes.Find(ctx, store.Query{Where: []store.Cond{store.Eq("account", account), store.Eq("source_id", vol.ID)}, Limit: 100})
			if err != nil {
				return updated, err
			}
			size, iops, tput := 0, 0, 0
			for _, m := range members {
				if m.Status != model.StatusMember {
					continue
				}
				size += m.SizeGiB
				iops += m.IOPS
				tput += m.Throughput
			}
			if size == 0 || (size == vol.SizeGiB && iops == vol.IOPS && tput == vol.Throughput) {
				continue
			}
			vol.SizeGiB, vol.IOPS, vol.Throughput = size, iops, tput
			if _, err := d.volumes.Put(ctx, vol); err != nil {
				return updated, err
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
