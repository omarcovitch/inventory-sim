// Package agentapi sends commands to the agents running on customer
// instances.
//
// An agent keeps one connection open to the platform. Post delivers a
// command over the instance's current connection. The agent acts on it
// asynchronously and reports what happens on the agent-reports queue.
//
// Post can fail in two ways that look alike to the caller. ErrGone means
// there is no open connection: the command was not delivered. ErrTimeout
// means the platform did not hear back: the command may or may not have
// been delivered.
package agentapi

import (
	"context"
	"errors"

	"inventory/infra/internal/link"
	"inventory/infra/rt"
	"inventory/infra/wire"
)

// Errors Post can return.
var (
	ErrGone    = errors.New("agentapi: no open connection to the instance's agent (not delivered)")
	ErrTimeout = errors.New("agentapi: timeout (the command may or may not have been delivered)")
)

// Post sends a command to the agent on an instance.
func Post(ctx context.Context, account, instance string, body []byte) error {
	r := link.Call(ctx, &wire.Request{Op: "agent.post", Agent: &wire.AgentArgs{Account: account, Instance: instance, Body: body}})
	if r.Err == nil {
		return nil
	}
	switch r.Err.Code {
	case wire.ErrCodeGone:
		return ErrGone
	case wire.ErrCodeTimeout, wire.ErrCodeUnavailable:
		return ErrTimeout
	}
	return rt.Err(r.Err)
}
