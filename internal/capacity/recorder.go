package capacity

import (
	"context"
	"sync"
)

// Kind tells whether units were read or write units.
type Kind uint8

const (
	// Read units: GetItem, Query, Scan, BatchGetItem, TransactGetItems.
	Read Kind = iota + 1
	// Write units: PutItem, UpdateItem, DeleteItem, BatchWriteItem,
	// TransactWriteItems (ConditionCheck included).
	Write
)

func (k Kind) String() string {
	switch k {
	case Read:
		return "read"
	case Write:
		return "write"
	}
	return "unknown"
}

// Usage is what one operation really consumed on one table and its
// indexes, whatever the request's ReturnConsumedCapacity.
type Usage struct {
	Kind     Kind
	Consumed Consumed
}

// Recorder collects the capacity consumed while serving one request. The
// server puts one in every request's context (WithRecorder); the engine
// records what it charges (Record, RecordTally) right where it builds the
// ConsumedCapacity of the response, so the recorder sees the units even
// when the client did not ask for them (throttling and metrics need them).
// Safe for concurrent use.
type Recorder struct {
	mu    sync.Mutex
	usage []Usage
}

// Add records units of one table.
func (r *Recorder) Add(kind Kind, c Consumed) {
	cp := Consumed{TableName: c.TableName, Table: c.Table}
	for k, v := range c.GSI {
		cp.AddGSI(k, v)
	}
	for k, v := range c.LSI {
		cp.AddLSI(k, v)
	}
	r.mu.Lock()
	r.usage = append(r.usage, Usage{Kind: kind, Consumed: cp})
	r.mu.Unlock()
}

// Usage returns what was recorded, in order (one entry per table and
// operation; a table can appear twice).
func (r *Recorder) Usage() []Usage {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Usage(nil), r.usage...)
}

// Total returns the units of a kind, all tables and indexes together.
func (r *Recorder) Total(kind Kind) float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	t := 0.0
	for _, u := range r.usage {
		if u.Kind == kind {
			t += u.Consumed.Total()
		}
	}
	return t
}

type recorderKey struct{}

// WithRecorder returns a context carrying r.
func WithRecorder(ctx context.Context, r *Recorder) context.Context {
	return context.WithValue(ctx, recorderKey{}, r)
}

// RecorderFrom returns the recorder of ctx, or nil.
func RecorderFrom(ctx context.Context) *Recorder {
	r, _ := ctx.Value(recorderKey{}).(*Recorder)
	return r
}

// Record adds c to the recorder of ctx, if any.
func Record(ctx context.Context, kind Kind, c Consumed) {
	if r := RecorderFrom(ctx); r != nil {
		r.Add(kind, c)
	}
}

// RecordTally adds every table of t to the recorder of ctx, if any.
func RecordTally(ctx context.Context, kind Kind, t *Tally) {
	r := RecorderFrom(ctx)
	if r == nil {
		return
	}
	for _, name := range t.order {
		r.Add(kind, *t.tables[name])
	}
}
