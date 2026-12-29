// Package rt is the runtime every service runs on.
//
// Each service replica runs as its own goroutine, and so does every
// goroutine a service starts. The simulator runs them one at a time and
// switches between them only at an infra call (store, queue, cloud, agent,
// or the calls in this package). Time is simulated: it moves only while
// goroutines wait for infra calls, never while code computes.
//
// Rules for code under services/ (tools/svccheck enforces them):
//   - start goroutines with Go or Group.Go, never with the go statement;
//   - use Mutex, never sync, and no channels;
//   - read the clock with Now and wait with Sleep, never the time package's clock;
//   - no package-level variables, except errors;
//   - a service package imports no other service package.
//
// Every replica is a separate process in production. Replicas share nothing
// but the store, the queues, the cloud and the agents.
package rt

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"inventory/infra/internal/link"
	"inventory/infra/wire"
)

// ErrShutdown means the simulation has ended.
var ErrShutdown = errors.New("rt: simulation ended")

// ErrJobTimeout means the job this goroutine is running has used up its
// time limit. Every infra call it or its goroutines make fails with it.
var ErrJobTimeout = errors.New("rt: job time limit exceeded")

// Err converts a wire error for the infra clients.
func Err(e *wire.Error) error {
	if e == nil {
		return nil
	}
	switch e.Code {
	case wire.ErrCodeShutdown:
		return ErrShutdown
	case wire.ErrCodeJobTimeout:
		return ErrJobTimeout
	case wire.ErrCodeMisuse:
		panic("rt: " + e.Msg)
	}
	return fmt.Errorf("%s: %s", e.Code, e.Msg)
}

func call(ctx context.Context, op string, a *wire.RTArgs) *wire.Reply {
	if a == nil {
		a = &wire.RTArgs{}
	}
	return link.Call(ctx, &wire.Request{Op: op, RT: a})
}

// Now returns this service's clock. Each service's clock may be a little
// off from the others', and from the store's.
func Now(ctx context.Context) time.Time {
	return time.Unix(0, link.FromCtx(ctx).Now).UTC()
}

// Sleep waits d of simulated time.
func Sleep(ctx context.Context, d time.Duration) error {
	return Err(call(ctx, "sleep", &wire.RTArgs{D: int64(d)}).Err)
}

// NewID returns a new unique id that starts with prefix.
func NewID(ctx context.Context, prefix string) string {
	r := call(ctx, "newid", &wire.RTArgs{Prefix: prefix})
	if r.Err != nil {
		panic(Err(r.Err))
	}
	return r.RT.ID
}

// Self returns this goroutine's service name and replica number.
func Self(ctx context.Context) (service string, replica int) {
	g := link.FromCtx(ctx)
	return g.Service, g.Replica
}

// Go starts fn on a new goroutine. It does not wait for it.
func Go(ctx context.Context, name string, fn func(ctx context.Context)) {
	r := call(ctx, "spawn", &wire.RTArgs{Name: name})
	if r.Err != nil {
		panic(Err(r.Err))
	}
	start(ctx, r.RT.GID, func(c context.Context) error { fn(c); return nil }, nil)
}

// Group runs goroutines and waits for them, like errgroup.
type Group struct {
	id    int64
	limit int
	err   error
}

// NewGroup returns a group that runs at most limit goroutines at once.
// A limit of 0 means no limit.
func NewGroup(ctx context.Context, limit int) *Group {
	r := call(ctx, "group.new", &wire.RTArgs{Limit: limit})
	if r.Err != nil {
		panic(Err(r.Err))
	}
	return &Group{id: r.RT.Group, limit: limit}
}

// Go starts fn on a new goroutine in the group. When the group is at its
// limit, Go waits until one of its goroutines ends.
func (g *Group) Go(ctx context.Context, fn func(ctx context.Context) error) {
	r := call(ctx, "group.go", &wire.RTArgs{Group: g.id})
	if r.Err != nil {
		panic(Err(r.Err))
	}
	start(ctx, r.RT.GID, fn, g)
}

// Wait waits for every goroutine in the group, and returns the first error
// one of them returned.
func (g *Group) Wait(ctx context.Context) error {
	r := call(ctx, "group.wait", &wire.RTArgs{Group: g.id})
	if r.Err != nil {
		return Err(r.Err)
	}
	return g.err
}

// Mutex is a lock for goroutines of one replica. Its zero value is unlocked.
// It is not shared with other replicas: they are other processes.
type Mutex struct {
	id int64
}

// Lock waits for the lock.
func (m *Mutex) Lock(ctx context.Context) {
	if m.id == 0 {
		r := call(ctx, "newmutex", nil)
		if r.Err != nil {
			panic(Err(r.Err))
		}
		m.id = r.RT.MID
	}
	if r := call(ctx, "lock", &wire.RTArgs{MID: m.id}); r.Err != nil {
		panic(Err(r.Err))
	}
}

// Unlock releases the lock.
func (m *Mutex) Unlock(ctx context.Context) {
	if r := call(ctx, "unlock", &wire.RTArgs{MID: m.id}); r.Err != nil {
		panic(Err(r.Err))
	}
}

// Log returns a logger that stamps each line with this goroutine's clock,
// service and replica.
func Log(ctx context.Context) *slog.Logger {
	return slog.New(&handler{g: link.FromCtx(ctx)})
}

type handler struct {
	g     *link.G
	attrs []slog.Attr
}

func (h *handler) Enabled(context.Context, slog.Level) bool { return true }

func (h *handler) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %-5s %s/%d %s", time.Unix(0, h.g.Now).UTC().Format("15:04:05.000"), r.Level, h.g.Service, h.g.Replica, r.Message)
	for _, a := range h.attrs {
		fmt.Fprintf(&b, " %s=%v", a.Key, a.Value)
	}
	r.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(&b, " %s=%v", a.Key, a.Value)
		return true
	})
	b.WriteByte('\n')
	h.g.Conn.WriteLog([]byte(b.String()))
	return nil
}

func (h *handler) WithAttrs(as []slog.Attr) slog.Handler {
	return &handler{g: h.g, attrs: append(append([]slog.Attr{}, h.attrs...), as...)}
}

func (h *handler) WithGroup(string) slog.Handler { return h }
