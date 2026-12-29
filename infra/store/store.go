// Package store is the client for the inventory store, a document store
// that every service shares.
//
// # Documents
//
// A collection holds flat documents keyed by (account, id). A document's
// fields are strings, integers, booleans and times. In Go, a document is a
// struct whose fields carry a `store:"name"` tag; untagged fields are not
// stored. A zero time is stored as an absent field.
//
// The store sets three fields itself on every write, and ignores any value
// a caller gives for them:
//
//	created_at  the store's clock when the document was inserted
//	updated_at  the store's clock at the latest write
//	rev         a number that grows with every write to the document
//
// The store's clock is its own. It is not any service's clock.
//
// # Writes
//
//   - Put replaces the whole document. A field the new document does not
//     have is removed.
//   - Update sets and unsets only the fields it names, and leaves the rest.
//   - A write can carry conditions on the stored document. The store checks
//     them and applies the write in one atomic step. A write is atomic per
//     document: there are no transactions across documents, and no locks.
//   - Bulk sends up to 500 writes in one call. Each write succeeds or fails
//     on its own, and the call reports a result for each.
//   - UpdateMany applies one update to every document that matches.
//
// # Reads and their cost
//
// Every query is charged for the documents it examines, not the ones it
// returns, and for the bytes it returns. The store runs a limited number of
// operations at once; the rest wait in line, so one service's expensive
// queries slow down every other service.
//
// A query uses an index when its conditions include an Eq or In condition
// on each of the index's fields from the first one, in order. It may end
// with one range condition (Lt, Lte, Gt, Gte, OlderThan, NewerThan) on the
// next field. The store picks the index that covers the most fields; among
// indexes that cover equally many, the one that examines the fewest
// documents. A query with no usable index examines every document in the
// collection.
//
// Results come in (account, id) order. Find returns at most Limit documents
// (at most 1000) and a cursor. Passing the cursor as After continues where
// the page ended without examining earlier documents. Skip examines the
// documents it skips.
//
// Fields limits the fields returned (a projection). Unrequested fields
// come back as zero values. Projection cuts the bytes returned, not the
// documents examined.
//
// The indexes are listed in the README.
//
// # Failures
//
// A call can fail with ErrUnavailable, which means nothing was applied, or
// with ErrTimeout, which means the call may or may not have been applied.
package store

import (
	"context"
	"errors"
	"reflect"
	"time"

	"inventory/infra/internal/link"
	"inventory/infra/rt"
	"inventory/infra/wire"
)

// Errors a store call can return.
var (
	// ErrTimeout: the call timed out. A write may or may not have been applied.
	ErrTimeout = errors.New("store: timeout (the write may or may not have been applied)")
	// ErrUnavailable: the store refused the call. Nothing was applied.
	ErrUnavailable = errors.New("store: unavailable (nothing was applied)")
	// ErrConditionFailed: a Put or Delete's conditions did not hold.
	ErrConditionFailed = errors.New("store: condition failed")
	// ErrInvalid: the call was malformed.
	ErrInvalid = errors.New("store: invalid call")
)

// Limits.
const (
	MaxFindLimit = 1000
	MaxBulkOps   = 500
	MaxInValues  = 1000
)

func convert(e *wire.Error) error {
	if e == nil {
		return nil
	}
	switch e.Code {
	case wire.ErrCodeTimeout:
		return ErrTimeout
	case wire.ErrCodeUnavailable:
		return ErrUnavailable
	case wire.ErrCodeInvalid:
		return errors.Join(ErrInvalid, errors.New(e.Msg))
	case "condition_failed":
		return ErrConditionFailed
	}
	return rt.Err(e)
}

// Fields are field values for an update: field name to a string, an
// integer, a bool, a time.Time, or a type based on one of them.
type Fields map[string]any

// Cond is a condition on a stored field.
type Cond struct{ c wire.Cond }

// Eq: the field equals v.
func Eq(field string, v any) Cond { return Cond{wire.Cond{Field: field, Op: wire.OpEq, V: toValue(v)}} }

// Ne: the field does not equal v. A missing field does not equal anything.
func Ne(field string, v any) Cond { return Cond{wire.Cond{Field: field, Op: wire.OpNe, V: toValue(v)}} }

// In: the field equals one of vs.
func In[V any](field string, vs ...V) Cond {
	return Cond{wire.Cond{Field: field, Op: wire.OpIn, Vs: values(vs)}}
}

// NotIn: the field equals none of vs. A missing field equals none.
func NotIn[V any](field string, vs ...V) Cond {
	return Cond{wire.Cond{Field: field, Op: wire.OpNin, Vs: values(vs)}}
}

// Lt: the field is less than v. A missing field is not less than anything.
func Lt(field string, v any) Cond { return Cond{wire.Cond{Field: field, Op: wire.OpLt, V: toValue(v)}} }

// Lte: the field is at most v.
func Lte(field string, v any) Cond {
	return Cond{wire.Cond{Field: field, Op: wire.OpLte, V: toValue(v)}}
}

// Gt: the field is greater than v.
func Gt(field string, v any) Cond { return Cond{wire.Cond{Field: field, Op: wire.OpGt, V: toValue(v)}} }

// Gte: the field is at least v.
func Gte(field string, v any) Cond {
	return Cond{wire.Cond{Field: field, Op: wire.OpGte, V: toValue(v)}}
}

// Exists: the field is present.
func Exists(field string) Cond { return Cond{wire.Cond{Field: field, Op: wire.OpExists}} }

// Missing: the field is absent.
func Missing(field string) Cond { return Cond{wire.Cond{Field: field, Op: wire.OpNotExists}} }

// OlderThan: the time field is earlier than the store's own clock minus d,
// at the moment the store evaluates the condition.
func OlderThan(field string, d time.Duration) Cond {
	return Cond{wire.Cond{Field: field, Op: wire.OpOlderThan, V: wire.Value{K: wire.KInt, I: int64(d)}}}
}

// NewerThan: the time field is at or after the store's own clock minus d.
func NewerThan(field string, d time.Duration) Cond {
	return Cond{wire.Cond{Field: field, Op: wire.OpNewerThan, V: wire.Value{K: wire.KInt, I: int64(d)}}}
}

func values[V any](vs []V) []wire.Value {
	out := make([]wire.Value, 0, len(vs))
	for _, v := range vs {
		out = append(out, toValue(v))
	}
	return out
}

func conds(cs []Cond) []wire.Cond {
	out := make([]wire.Cond, 0, len(cs))
	for _, c := range cs {
		out = append(out, c.c)
	}
	return out
}

// Query selects documents.
type Query struct {
	Where  []Cond
	Fields []string // projection; nil returns every field
	Limit  int      // default 100, at most 1000
	Skip   int
	After  string // a cursor from the previous page
}

// Update changes the fields it names in one document.
type Update struct {
	Set         Fields
	SetOnInsert Fields // written only when the update inserts the document
	Unset       []string
	If          []Cond // the update applies only while every condition holds
	Upsert      bool   // insert the document when it does not exist
}

// Result reports one write.
type Result struct {
	Matched  bool // a document existed and its conditions held
	Modified bool // a stored value changed
	Inserted bool
	Err      error // set only in Bulk results
}

// Collection is one collection of T documents.
type Collection[T any] struct {
	name string
}

// Open returns the collection called name.
func Open[T any](name string) *Collection[T] {
	fieldsOf(reflect.TypeOf((*T)(nil)).Elem()) // panics early on a bad type
	return &Collection[T]{name: name}
}

func (c *Collection[T]) call(ctx context.Context, op string, a *wire.StoreArgs) (*wire.StoreReply, error) {
	a.Coll = c.name
	r := link.Call(ctx, &wire.Request{Op: op, Store: a})
	if r.Err != nil {
		return nil, convert(r.Err)
	}
	return r.Store, nil
}

// Get reads one document. fields limits the fields returned.
func (c *Collection[T]) Get(ctx context.Context, account, id string, fields ...string) (T, bool, error) {
	var zero T
	r, err := c.call(ctx, "store.get", &wire.StoreArgs{Account: account, ID: id, Fields: fields})
	if err != nil || !r.Found {
		return zero, false, err
	}
	return decode[T](r.Doc), true, nil
}

// Find returns one page of the documents that match q, and the cursor for
// the next page, which is empty after the last page.
func (c *Collection[T]) Find(ctx context.Context, q Query) ([]T, string, error) {
	r, err := c.call(ctx, "store.find", &wire.StoreArgs{Where: conds(q.Where), Fields: q.Fields, Limit: q.Limit, Skip: q.Skip, After: q.After})
	if err != nil {
		return nil, "", err
	}
	out := make([]T, 0, len(r.Docs))
	for _, d := range r.Docs {
		out = append(out, decode[T](d))
	}
	return out, r.Next, nil
}

// Count returns how many documents match. It examines them all.
func (c *Collection[T]) Count(ctx context.Context, where ...Cond) (int, error) {
	r, err := c.call(ctx, "store.count", &wire.StoreArgs{Where: conds(where)})
	if err != nil {
		return 0, err
	}
	return r.N, nil
}

// Put replaces the whole document (inserting it if absent) and returns it
// as stored. With conditions, it applies only while they hold on the stored
// document, and otherwise returns ErrConditionFailed.
func (c *Collection[T]) Put(ctx context.Context, doc T, cond ...Cond) (T, error) {
	var zero T
	r, err := c.call(ctx, "store.put", &wire.StoreArgs{Doc: encode(doc), If: conds(cond)})
	if err != nil {
		return zero, err
	}
	return decode[T](r.Result.Doc), nil
}

// Update applies u to one document.
func (c *Collection[T]) Update(ctx context.Context, account, id string, u Update) (Result, error) {
	r, err := c.call(ctx, "store.update", &wire.StoreArgs{
		Account: account, ID: id, Set: encodeFields(u.Set), SetOnInsert: encodeFields(u.SetOnInsert),
		Unset: u.Unset, If: conds(u.If), Upsert: u.Upsert,
	})
	if err != nil {
		return Result{}, err
	}
	return Result{Matched: r.Result.Matched, Modified: r.Result.Modified, Inserted: r.Result.Inserted}, nil
}

// UpdateMany sets fields on every document that matches where, and returns
// how many it changed.
func (c *Collection[T]) UpdateMany(ctx context.Context, where []Cond, set Fields) (int, error) {
	r, err := c.call(ctx, "store.updatemany", &wire.StoreArgs{Where: conds(where), Set: encodeFields(set)})
	if err != nil {
		return 0, err
	}
	return r.N, nil
}

// Delete removes one document. With conditions, it removes it only while
// they hold. It reports whether a document was removed.
func (c *Collection[T]) Delete(ctx context.Context, account, id string, cond ...Cond) (bool, error) {
	r, err := c.call(ctx, "store.delete", &wire.StoreArgs{Account: account, ID: id, If: conds(cond)})
	if err != nil {
		return false, err
	}
	return r.Result.Matched, nil
}

// Op is one write in a Bulk call.
type Op struct{ op wire.BulkOp }

// PutOp replaces a whole document, as Put does.
func PutOp[T any](doc T, cond ...Cond) Op {
	return Op{wire.BulkOp{Kind: "put", Doc: encode(doc), If: conds(cond)}}
}

// UpdateOp applies an update, as Update does.
func UpdateOp(account, id string, u Update) Op {
	return Op{wire.BulkOp{Kind: "update", Account: account, ID: id, Set: encodeFields(u.Set),
		SetOnInsert: encodeFields(u.SetOnInsert), Unset: u.Unset, If: conds(u.If), Upsert: u.Upsert}}
}

// DeleteOp removes a document, as Delete does.
func DeleteOp(account, id string, cond ...Cond) Op {
	return Op{wire.BulkOp{Kind: "delete", Account: account, ID: id, If: conds(cond)}}
}

// Bulk applies up to MaxBulkOps writes. Each one succeeds or fails on its
// own; results are in the order of ops. When the call itself fails, the
// error says so and the results are nil: with ErrTimeout, any of the writes
// may have been applied.
func (c *Collection[T]) Bulk(ctx context.Context, ops []Op) ([]Result, error) {
	a := &wire.StoreArgs{Ops: make([]wire.BulkOp, 0, len(ops))}
	for _, o := range ops {
		a.Ops = append(a.Ops, o.op)
	}
	r, err := c.call(ctx, "store.bulk", a)
	if err != nil {
		return nil, err
	}
	out := make([]Result, 0, len(r.Results))
	for _, ir := range r.Results {
		out = append(out, Result{Matched: ir.Matched, Modified: ir.Modified, Inserted: ir.Inserted, Err: convert(ir.Err)})
	}
	return out, nil
}
