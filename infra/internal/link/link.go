// Package link carries calls from service goroutines to the simulator.
//
// Every call goes through one pump goroutine, in both directions. The
// simulator runs one service goroutine at a time, so the pump is also what
// orders one goroutine's memory writes before the next one's reads.
package link

import (
	"context"
	"fmt"
	"io"
	"net/rpc"
	"runtime"
	"sync"

	"inventory/infra/wire"
)

// Transport moves requests to the simulator and replies back.
type Transport interface {
	// Start gives the channel every reply must be delivered on.
	Start(replies chan<- *wire.Reply)
	// Send sends a request without waiting for its reply.
	Send(req *wire.Request)
	Close() error
}

type pending struct {
	req *wire.Request
	ch  chan *wire.Reply
}

// Conn is one connection to the simulator.
type Conn struct {
	tr      Transport
	reqs    chan pending
	replies chan *wire.Reply
	closed  chan struct{}
	once    sync.Once

	logMu sync.Mutex
	log   io.Writer
}

// NewConn starts the pump over tr. Logs from services go to log.
func NewConn(tr Transport, log io.Writer) *Conn {
	c := &Conn{
		tr:      tr,
		reqs:    make(chan pending),
		replies: make(chan *wire.Reply, 64),
		closed:  make(chan struct{}),
		log:     log,
	}
	tr.Start(c.replies)
	go c.pump()
	return c
}

func (c *Conn) pump() {
	var seq uint64
	waiters := map[uint64]chan *wire.Reply{}
	for {
		select {
		case p := <-c.reqs:
			seq++
			p.req.Seq = seq
			waiters[seq] = p.ch
			c.tr.Send(p.req)
		case r := <-c.replies:
			if ch, ok := waiters[r.Seq]; ok {
				delete(waiters, r.Seq)
				ch <- r
			}
		case <-c.closed:
			for s, ch := range waiters {
				ch <- &wire.Reply{Seq: s, Err: &wire.Error{Code: wire.ErrCodeShutdown, Msg: "simulator connection closed"}}
			}
			return
		}
	}
}

// Close stops the pump and fails every call still waiting.
func (c *Conn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.tr.Close()
}

// WriteLog writes one log line.
func (c *Conn) WriteLog(line []byte) {
	c.logMu.Lock()
	defer c.logMu.Unlock()
	_, _ = c.log.Write(line)
}

// G is one simulated goroutine.
type G struct {
	Conn    *Conn
	GID     int64
	Service string
	Replica int
	Now     int64
}

type ctxKey struct{}

// WithG returns ctx carrying g.
func WithG(ctx context.Context, g *G) context.Context {
	return context.WithValue(ctx, ctxKey{}, g)
}

// FromCtx returns the goroutine ctx belongs to. It panics when ctx did not
// come from the runtime.
func FromCtx(ctx context.Context) *G {
	g, _ := ctx.Value(ctxKey{}).(*G)
	if g == nil {
		panic("infra: this context did not come from the runtime; pass the ctx your Run, rt.Go or Group.Go function was given")
	}
	return g
}

// Call sends req for ctx's goroutine and waits for its reply.
func Call(ctx context.Context, req *wire.Request) *wire.Reply {
	g := FromCtx(ctx)
	req.GID = g.GID
	ch := make(chan *wire.Reply, 1)
	select {
	case g.Conn.reqs <- pending{req: req, ch: ch}:
	case <-g.Conn.closed:
		return &wire.Reply{Err: &wire.Error{Code: wire.ErrCodeShutdown, Msg: "simulator connection closed"}}
	}
	r := <-ch
	if r.Now != 0 {
		g.Now = r.Now
	}
	if r.Err != nil && r.Err.Code == wire.ErrCodeShutdown && g.GID != 0 {
		// The simulation is over: end this goroutine wherever it is.
		runtime.Goexit()
	}
	return r
}

// RPCTransport talks to a simulator process over net/rpc.
type RPCTransport struct {
	c   *rpc.Client
	out chan<- *wire.Reply
}

// DialRPC connects to the simulator listening on a unix socket.
func DialRPC(socket string) (*RPCTransport, error) {
	c, err := rpc.Dial("unix", socket)
	if err != nil {
		return nil, fmt.Errorf("dial simulator: %w", err)
	}
	return &RPCTransport{c: c}, nil
}

// Start implements Transport.
func (t *RPCTransport) Start(replies chan<- *wire.Reply) { t.out = replies }

// Send implements Transport.
func (t *RPCTransport) Send(req *wire.Request) {
	go func() {
		var rep wire.Reply
		if err := t.c.Call("Engine.Call", req, &rep); err != nil {
			rep = wire.Reply{Err: &wire.Error{Code: wire.ErrCodeShutdown, Msg: err.Error()}}
		}
		rep.Seq = req.Seq
		t.out <- &rep
	}()
}

// Close implements Transport.
func (t *RPCTransport) Close() error { return t.c.Close() }
