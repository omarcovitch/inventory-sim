// Package connections records agents connecting and disconnecting, and
// moves the volumes on their instance between monitored and unmonitored.
package connections

import (
	"context"
	"encoding/json"
	"time"

	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// Connections is one replica.
type Connections struct {
	conns   *store.Collection[model.Connection]
	volumes *store.Collection[model.Volume]
}

// New returns a replica.
func New() rt.Runner {
	return &Connections{
		conns:   store.Open[model.Connection](model.Connections),
		volumes: store.Open[model.Volume](model.Volumes),
	}
}

// Run takes connection events until the simulation ends.
func (c *Connections) Run(ctx context.Context) error {
	for {
		msgs, err := queue.Receive(ctx, model.ConnectionEvents, 10, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		for _, m := range msgs {
			var ev model.ConnectionEvent
			if err := json.Unmarshal(m.Body, &ev); err != nil {
				rt.Log(ctx).Error("bad event", "err", err)
				_ = queue.Delete(ctx, model.ConnectionEvents, m.Receipt)
				continue
			}
			if err := c.handle(ctx, ev); err != nil {
				rt.Log(ctx).Error("event failed", "instance", ev.Instance, "err", err)
				continue
			}
			if err := queue.Delete(ctx, model.ConnectionEvents, m.Receipt); err != nil {
				rt.Log(ctx).Warn("delete failed", "err", err)
			}
		}
	}
}

func (c *Connections) handle(ctx context.Context, ev model.ConnectionEvent) error {
	if ev.Kind != "connect" && ev.Kind != "disconnect" {
		return nil
	}
	old, found, err := c.conns.Get(ctx, ev.Account, ev.Instance)
	if err != nil {
		return err
	}
	closed := ev.Kind == "disconnect"
	if found && !applies(old, ev) {
		// Stale or repeated. A redelivery may still owe the volumes their
		// move, so make the one the record calls for.
		closed = old.Closed
	} else {
		cond := store.Missing("rev")
		if found {
			cond = store.Eq("rev", old.Rev)
		}
		// A disconnect leaves a closed record, so that a connect arriving
		// after it is recognised as late. Losing a race redelivers the event.
		if _, err := c.conns.Put(ctx, model.Connection{Account: ev.Account, Instance: ev.Instance,
			ConnectionID: ev.ConnectionID, ConnectedAt: ev.At, Closed: closed}, cond); err != nil {
			return err
		}
	}
	if !closed {
		return c.flip(ctx, ev.Account, ev.Instance, model.StatusUnmonitored, model.StatusMonitored)
	}
	// Agents reconnect within seconds: a volume its agent reported on in the
	// last two minutes keeps its status, so a reconnect does not flap it.
	return c.flip(ctx, ev.Account, ev.Instance, model.StatusMonitored, model.StatusUnmonitored, rt.Now(ctx).Add(-2*time.Minute))
}

// applies reports whether ev is newer than what the record says.
func applies(old model.Connection, ev model.ConnectionEvent) bool {
	if old.ConnectionID == ev.ConnectionID {
		return ev.Kind == "disconnect" && !old.Closed // a connection closes once
	}
	return ev.At.After(old.ConnectedAt)
}

// flip moves the instance's volumes in status from to status to, except
// those reported on after since.
func (c *Connections) flip(ctx context.Context, account, instance string, from, to model.Status, since ...time.Time) error {
	after := ""
	for {
		vols, next, err := c.volumes.Find(ctx, store.Query{Where: []store.Cond{store.Eq("account", account), store.Eq("attached_to", instance)}, Limit: 1000, After: after})
		if err != nil {
			return err
		}
		for _, v := range vols {
			if v.Status != from || (len(since) > 0 && v.LastUtilizationAt.After(since[0])) {
				continue
			}
			// Only the status, and only if nobody has changed it meanwhile.
			if _, err := c.volumes.Update(ctx, account, v.ID, store.Update{
				Set: store.Fields{"status": to}, If: []store.Cond{store.Eq("status", from)},
			}); err != nil {
				return err
			}
		}
		if next == "" {
			return nil
		}
		after = next
	}
}
