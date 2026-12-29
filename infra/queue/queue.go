// Package queue is the client for the message queues.
//
// Delivery is at least once. A received message stays invisible to other
// receivers for the queue's visibility timeout; if it is not deleted by
// then, it is delivered again, and ReceiveCount grows. A message can also
// be delivered more than once without that. Standard queues do not keep
// order.
//
// A FIFO queue keeps order within a message group: it delivers a group's
// next message only after the previous one was deleted. Groups are not
// ordered with each other.
//
// The queues are listed in the README.
package queue

import (
	"context"
	"errors"
	"time"

	"inventory/infra/internal/link"
	"inventory/infra/rt"
	"inventory/infra/wire"
)

// Errors a queue call can return.
var (
	ErrUnavailable = errors.New("queue: unavailable (nothing was done)")
	ErrInvalid     = errors.New("queue: invalid call")
)

// Limits.
const (
	MaxBatch   = 10
	MaxWait    = 20 * time.Second
	MaxBodyLen = 256 << 10
)

func convert(e *wire.Error) error {
	if e == nil {
		return nil
	}
	switch e.Code {
	case wire.ErrCodeUnavailable, wire.ErrCodeTimeout:
		return ErrUnavailable
	case wire.ErrCodeInvalid:
		return errors.Join(ErrInvalid, errors.New(e.Msg))
	}
	return rt.Err(e)
}

// Message is a received message.
type Message struct {
	ID           string
	Body         []byte
	Receipt      string // pass to Delete
	ReceiveCount int
	Group        string
	SentAt       time.Time
}

// Entry is one message to send.
type Entry struct {
	Body  []byte
	Delay time.Duration // the message becomes visible after Delay
	Group string        // FIFO queues only
}

func call(ctx context.Context, op string, a *wire.QueueArgs) (*wire.QueueReply, error) {
	r := link.Call(ctx, &wire.Request{Op: op, Queue: a})
	if r.Err != nil {
		return nil, convert(r.Err)
	}
	return r.Queue, nil
}

// Send sends one message.
func Send(ctx context.Context, queue string, e Entry) error {
	_, err := call(ctx, "queue.send", &wire.QueueArgs{Queue: queue, Entries: []wire.QEntry{{Body: e.Body, Delay: int64(e.Delay), Group: e.Group}}})
	return err
}

// SendBatch sends up to MaxBatch messages in one call. It returns an error
// per entry (nil when that entry was sent), or an error for the whole call.
func SendBatch(ctx context.Context, queue string, es []Entry) ([]error, error) {
	a := &wire.QueueArgs{Queue: queue}
	for _, e := range es {
		a.Entries = append(a.Entries, wire.QEntry{Body: e.Body, Delay: int64(e.Delay), Group: e.Group})
	}
	r, err := call(ctx, "queue.sendbatch", a)
	if err != nil {
		return nil, err
	}
	out := make([]error, len(r.Errs))
	for i, e := range r.Errs {
		if e.Code != "" {
			out[i] = convert(&e)
		}
	}
	return out, nil
}

// Receive returns up to max messages (at most MaxBatch). When none is
// visible it waits up to wait (at most MaxWait) for one, and may return none.
func Receive(ctx context.Context, queue string, max int, wait time.Duration) ([]Message, error) {
	r, err := call(ctx, "queue.receive", &wire.QueueArgs{Queue: queue, Max: max, Wait: int64(wait)})
	if err != nil {
		return nil, err
	}
	out := make([]Message, 0, len(r.Msgs))
	for _, m := range r.Msgs {
		out = append(out, Message{ID: m.ID, Body: m.Body, Receipt: m.Receipt, ReceiveCount: m.ReceiveCount, Group: m.Group, SentAt: time.Unix(0, m.SentAt).UTC()})
	}
	return out, nil
}

// Delete deletes a received message. Deleting it after its visibility
// timeout ended, when it may have been delivered again, still deletes it.
func Delete(ctx context.Context, queue string, receipt string) error {
	_, err := call(ctx, "queue.delete", &wire.QueueArgs{Queue: queue, Receipts: []string{receipt}})
	return err
}

// DeleteBatch deletes up to MaxBatch received messages.
func DeleteBatch(ctx context.Context, queue string, receipts []string) error {
	_, err := call(ctx, "queue.delete", &wire.QueueArgs{Queue: queue, Receipts: receipts})
	return err
}
