package rt

import (
	"context"
	"fmt"
	"io"
	"runtime"
	"runtime/debug"
	"sync"
	"time"

	"inventory/infra/internal/link"
	"inventory/infra/wire"
)

// Runner is one replica of a service. Run returns when the simulation ends.
type Runner interface {
	Run(ctx context.Context) error
}

// Service is a service and how to start one replica of it.
type Service struct {
	Name     string
	Replicas int
	// New builds a replica. It is called again after a replica crashes.
	New func() Runner
}

// restartDelay is how long a crashed replica stays down.
const restartDelay = 5 * time.Second

var running sync.WaitGroup

// start runs fn on the goroutine gid that the simulator just created.
func start(parent context.Context, gid int64, fn func(ctx context.Context) error, grp *Group) {
	conn := link.FromCtx(parent).Conn
	running.Add(1)
	go func() {
		defer running.Done()
		g := &link.G{Conn: conn, GID: gid}
		ctx := link.WithG(context.Background(), g)
		r := call(ctx, "start", nil)
		if r.Err != nil {
			return
		}
		g.Service, g.Replica = r.RT.Service, r.RT.Replica
		err, panicked := protect(ctx, fn)
		if grp != nil && err != nil && grp.err == nil {
			grp.err = err
		}
		a := &wire.RTArgs{}
		if err != nil {
			a.ErrMsg = err.Error()
		}
		a.Panic = panicked
		call(ctx, "done", a)
	}()
}

func protect(ctx context.Context, fn func(ctx context.Context) error) (err error, panicked string) {
	defer func() {
		if p := recover(); p != nil {
			panicked = fmt.Sprintf("%v\n%s", p, debug.Stack())
			Log(ctx).Error("panic", "value", fmt.Sprint(p))
		}
	}()
	return fn(ctx), ""
}

// Main connects the services to the simulator over tr, runs every replica,
// and returns when the simulation ends. Service logs go to logs.
func Main(tr link.Transport, logs io.Writer, services []Service) error {
	// One goroutine runs at a time; one thread makes the handoffs cheap.
	runtime.GOMAXPROCS(1)
	debug.SetGCPercent(400)
	conn := link.NewConn(tr, logs)
	defer conn.Close()
	root := link.WithG(context.Background(), &link.G{Conn: conn, GID: 0})
	specs := make([]wire.ServiceSpec, 0, len(services))
	for _, s := range services {
		specs = append(specs, wire.ServiceSpec{Name: s.Name, Replicas: s.Replicas})
	}
	r := link.Call(root, &wire.Request{Op: "hello", RT: &wire.RTArgs{Services: specs}})
	if r.Err != nil {
		return fmt.Errorf("hello: %s", r.Err.Msg)
	}
	i := 0
	for _, s := range services {
		for n := 0; n < s.Replicas; n++ {
			startReplica(root, r.RT.Roots[i], s)
			i++
		}
	}
	running.Wait()
	return nil
}

func startReplica(root context.Context, gid int64, s Service) {
	start(root, gid, func(ctx context.Context) error {
		for {
			err, panicked := protect(ctx, func(c context.Context) error { return s.New().Run(c) })
			if err == ErrShutdown {
				return nil
			}
			msg := panicked
			if msg == "" && err != nil {
				msg = err.Error()
			}
			if msg == "" {
				msg = "Run returned"
			}
			if r := call(ctx, "crash", &wire.RTArgs{Panic: msg}); r.Err != nil {
				return nil
			}
			if Sleep(ctx, restartDelay) != nil {
				return nil
			}
		}
	}, nil)
}

// Dial connects to a simulator listening on a unix socket.
func Dial(socket string) (link.Transport, error) {
	return link.DialRPC(socket)
}
