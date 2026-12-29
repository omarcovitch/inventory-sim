// Package cloud is the client for the customers' cloud API.
//
// The API is rate limited per account and region. The customer's own
// tooling spends the same budget, so the limit discovery sees changes from
// minute to minute. A throttled call returns ErrThrottled and says nothing
// about the resources it asked for.
//
// The API is eventually consistent. A resource created a moment ago may be
// missing from listings for up to a minute or so, and one deleted a moment
// ago may still be listed.
//
// Listings are paged: pass NextToken back until it comes back empty. Pages
// cost one call each, whatever their size.
//
// A region the account cannot use returns ErrUnauthorized.
package cloud

import (
	"context"
	"errors"
	"time"

	"inventory/infra/internal/link"
	"inventory/infra/rt"
	"inventory/infra/wire"
)

// Errors a cloud call can return.
var (
	ErrThrottled    = errors.New("cloud: throttled")
	ErrUnauthorized = errors.New("cloud: unauthorized operation in this region")
	ErrUnavailable  = errors.New("cloud: service unavailable")
	ErrInvalid      = errors.New("cloud: invalid call")
)

// Limits.
const (
	MaxResults  = 1000 // largest page
	MaxIDs      = 1000 // most ids one describe call can name
	MaxTypes    = 100  // most instance types one call can name
	DefaultPage = 100
)

// Volume tags the platform sets on the volumes it creates.
const (
	TagManagedBy = "platform:managed-by" // "platform" on every volume the platform created
	TagSource    = "platform:source"     // the id of the volume a member volume belongs to
	TagArray     = "platform:array"      // the action that built a member volume's array
)

func convert(e *wire.Error) error {
	if e == nil {
		return nil
	}
	switch e.Code {
	case wire.ErrCodeThrottled:
		return ErrThrottled
	case wire.ErrCodeUnauthorized:
		return ErrUnauthorized
	case wire.ErrCodeUnavailable, wire.ErrCodeTimeout:
		return ErrUnavailable
	case wire.ErrCodeInvalid:
		return errors.Join(ErrInvalid, errors.New(e.Msg))
	}
	return rt.Err(e)
}

// Volume is a block volume.
//
// IOPS and Throughput (MB/s) are what the volume is provisioned with. A gp3
// volume gets at least 3000 IOPS and 125 MB/s, whatever was asked for.
type Volume struct {
	ID         string
	Region     string
	SizeGiB    int
	Type       string // gp2, gp3, io1, io2, st1, sc1, standard
	IOPS       int
	Throughput int
	State      string // creating, available, in-use, deleting
	AttachedTo string // instance id, empty when detached
	Tags       map[string]string
	CreateTime time.Time
}

// Instance is a virtual machine.
type Instance struct {
	ID         string
	Region     string
	Type       string
	State      string // pending, running, stopped, terminated
	LaunchTime time.Time
}

// InstanceType describes an instance type. These do not change.
type InstanceType struct {
	Name       string
	VCPUs      int
	MemoryMiB  int
	MaxVolumes int
}

// Page is one page of a listing.
type Page struct {
	MaxResults int    // default DefaultPage, at most MaxResults
	NextToken  string // from the previous page
}

func call(ctx context.Context, op string, a *wire.CloudArgs) (*wire.CloudReply, error) {
	r := link.Call(ctx, &wire.Request{Op: op, Cloud: a})
	if r.Err != nil {
		return nil, convert(r.Err)
	}
	return r.Cloud, nil
}

// Regions lists the regions the account has enabled.
func Regions(ctx context.Context, account string) ([]string, error) {
	r, err := call(ctx, "cloud.regions", &wire.CloudArgs{Account: account})
	if err != nil {
		return nil, err
	}
	return r.Regions, nil
}

// DescribeVolumes lists volumes in a region, or only those named by ids
// (then unknown ids are left out of the result, not an error).
func DescribeVolumes(ctx context.Context, account, region string, ids []string, p Page) ([]Volume, string, error) {
	r, err := call(ctx, "cloud.volumes", &wire.CloudArgs{Account: account, Region: region, IDs: ids, MaxResults: p.MaxResults, NextToken: p.NextToken})
	if err != nil {
		return nil, "", err
	}
	return volumes(r), r.NextToken, nil
}

// DescribeVolumesByTags lists the volumes in a region that carry every one
// of tags. The cloud reads a page of the region's volumes and then filters
// it: a page can come back with fewer volumes than MaxResults, or none, and
// still have a NextToken.
func DescribeVolumesByTags(ctx context.Context, account, region string, tags map[string]string, p Page) ([]Volume, string, error) {
	if len(tags) == 0 {
		return nil, "", errors.Join(ErrInvalid, errors.New("no tags to filter by"))
	}
	r, err := call(ctx, "cloud.volumes", &wire.CloudArgs{Account: account, Region: region, Tags: tags, MaxResults: p.MaxResults, NextToken: p.NextToken})
	if err != nil {
		return nil, "", err
	}
	return volumes(r), r.NextToken, nil
}

func volumes(r *wire.CloudReply) []Volume {
	out := make([]Volume, 0, len(r.Volumes))
	for _, v := range r.Volumes {
		out = append(out, Volume{ID: v.ID, Region: v.Region, SizeGiB: v.SizeGiB, Type: v.Type, IOPS: v.IOPS, Throughput: v.Throughput,
			State: v.State, AttachedTo: v.AttachedTo, Tags: v.Tags, CreateTime: time.Unix(0, v.CreateTime).UTC()})
	}
	return out
}

// DescribeInstances lists instances in a region, or only those named by ids.
func DescribeInstances(ctx context.Context, account, region string, ids []string, p Page) ([]Instance, string, error) {
	r, err := call(ctx, "cloud.instances", &wire.CloudArgs{Account: account, Region: region, IDs: ids, MaxResults: p.MaxResults, NextToken: p.NextToken})
	if err != nil {
		return nil, "", err
	}
	out := make([]Instance, 0, len(r.Instances))
	for _, i := range r.Instances {
		out = append(out, Instance{ID: i.ID, Region: i.Region, Type: i.Type, State: i.State, LaunchTime: time.Unix(0, i.LaunchTime).UTC()})
	}
	return out, r.NextToken, nil
}

// DescribeInstanceTypes describes up to MaxTypes instance types.
func DescribeInstanceTypes(ctx context.Context, account, region string, types []string) ([]InstanceType, error) {
	r, err := call(ctx, "cloud.instancetypes", &wire.CloudArgs{Account: account, Region: region, Types: types})
	if err != nil {
		return nil, err
	}
	out := make([]InstanceType, 0, len(r.Types))
	for _, t := range r.Types {
		out = append(out, InstanceType{Name: t.Name, VCPUs: t.VCPUs, MemoryMiB: t.MemoryMiB, MaxVolumes: t.MaxVolumes})
	}
	return out, nil
}
