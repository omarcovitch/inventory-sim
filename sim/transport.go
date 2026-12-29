package sim

import (
	"net"
	"net/rpc"

	"inventory/infra/wire"
)

// RPCService exposes the engine over net/rpc as "Engine".
type RPCService struct{ e *Engine }

// Call runs one request.
func (s *RPCService) Call(req *wire.Request, rep *wire.Reply) error {
	*rep = *s.e.Submit(req)
	return nil
}

// Serve accepts service connections on l.
func (e *Engine) Serve(l net.Listener) error {
	srv := rpc.NewServer()
	if err := srv.RegisterName("Engine", &RPCService{e: e}); err != nil {
		return err
	}
	go srv.Accept(l)
	return nil
}

// InProc carries calls straight into an engine in the same process.
type InProc struct {
	E   *Engine
	out chan<- *wire.Reply
}

// Start implements the runtime's transport.
func (t *InProc) Start(r chan<- *wire.Reply) { t.out = r }

// Send implements the runtime's transport.
func (t *InProc) Send(req *wire.Request) {
	t.E.SubmitTo(req, t.out)
}

// Close implements the runtime's transport.
func (t *InProc) Close() error { return nil }
