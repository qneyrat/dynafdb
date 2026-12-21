package engine

import (
	"context"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Admission of batch requests by the capacity gate of the context
// (capacity.Gate, set by the server's throttling): once the whole request
// is validated, each table is asked how many of its requests may run, with
// an estimate of their units (WriteUnits of the item put or of the key
// deleted; 0.5 or 1 per key read, sizes unknown before reading). What it
// refuses goes to UnprocessedItems or UnprocessedKeys; when no table admits
// anything, the request fails with the first refusal
// (ProvisionedThroughputExceededException or ThrottlingException), as
// DynamoDB does when it can process none of the items.

// gateKeys trims the keys of each BatchGetItem table to what the gate
// admits and returns the others by table.
func gateKeys(ctx context.Context, tables []*batchGetTable) (map[string][]types.Item, error) {
	g := capacity.GateFrom(ctx)
	if g == nil {
		return nil, nil
	}
	deferred := map[string][]types.Item{}
	var firstErr error
	admitted := 0
	for _, bt := range tables {
		units := make([]float64, len(bt.keys))
		for i := range units {
			units[i] = capacity.ReadUnits(0, bt.consistent)
		}
		n, err := g.Admit(bt.name, capacity.Read, units)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		n = max(0, min(n, len(bt.keys)))
		if n < len(bt.keys) {
			deferred[bt.name] = append([]types.Item(nil), bt.keys[n:]...)
		}
		bt.keys = bt.keys[:n]
		admitted += n
	}
	if admitted == 0 && firstErr != nil {
		return nil, firstErr
	}
	return deferred, nil
}

// gateWrites splits the validated writes of BatchWriteItem (grouped by
// table, in names order) into those the gate admits and those deferred.
func gateWrites(ctx context.Context, names []string, writes []batchWrite) (run, deferred []batchWrite, err error) {
	g := capacity.GateFrom(ctx)
	if g == nil {
		return writes, nil, nil
	}
	var firstErr error
	for _, name := range names {
		var ws []batchWrite
		for _, w := range writes {
			if w.table == name {
				ws = append(ws, w)
			}
		}
		units := make([]float64, len(ws))
		for i, w := range ws {
			units[i] = capacity.WriteUnits(w.size)
		}
		n, err := g.Admit(name, capacity.Write, units)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		n = max(0, min(n, len(ws)))
		run = append(run, ws[:n]...)
		deferred = append(deferred, ws[n:]...)
	}
	if len(run) == 0 && firstErr != nil {
		return nil, nil, firstErr
	}
	return run, deferred, nil
}
