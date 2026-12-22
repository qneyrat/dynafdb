package engine

import (
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Prefetcher is implemented by mutation hooks that read keys of their own
// in OnMutation (package mrec: the item's replication stamp). Check calls
// Prefetch with the key of the item before it waits for the item's read,
// so that the hook can start its reads in tx (futures kept in
// tx.Scratch()) and OnMutation does not add a round trip. A write applied
// without Check (restores, imports, replication) calls no Prefetch: the
// hook then reads as usual.
type Prefetcher interface {
	Prefetch(tx *Tx, t *catalog.Table, key types.Item)
}

func (e *Engine) prefetch(tx *Tx, t *catalog.Table, key types.Item) {
	for _, h := range e.hooks {
		if p, ok := h.(Prefetcher); ok {
			p.Prefetch(tx, t, key)
		}
	}
}
