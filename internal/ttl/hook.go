package ttl

import (
	"context"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Hook maintains the TTL index (keys.TTLKey) in every item write of a
// table whose TTL is enabled (ENABLING or ENABLED): the entry of the old
// expiry is cleared and the entry of the new one set, both blind writes
// (no conflict). Only a Number attribute has an entry.
type Hook struct{}

// Hook returns the mutation hook of the service.
func (s *Service) Hook() engine.MutationHook { return Hook{} }

// Name implements engine.MutationHook.
func (Hook) Name() string { return "ttl" }

// OnMutation implements engine.MutationHook.
func (Hook) OnMutation(_ context.Context, m *engine.Mutation) error {
	t := m.Table
	if !t.TTL.Enabled {
		return nil
	}
	attr := t.TTL.AttributeName
	oldExp, oldOK := itemExpiry(m.Old, attr)
	newExp, newOK := itemExpiry(m.New, attr)
	if newOK && tooOld(newExp, m.Tx.Now) {
		newOK = false
	}
	if oldOK == newOK && oldExp == newExp {
		return nil
	}
	if oldOK {
		k, err := keys.TTLKey(t.Prefix, t.KeySchema, m.Key, oldExp)
		if err != nil {
			return err
		}
		m.Tx.Tr.Clear(fdb.Key(k))
	}
	if newOK {
		return setEntry(m.Tx.Tr, t, m.Key, newExp)
	}
	return nil
}

func setEntry(tr fdb.Transaction, t *catalog.Table, key types.Item, exp uint64) error {
	k, err := keys.TTLKey(t.Prefix, t.KeySchema, key, exp)
	if err != nil {
		return err
	}
	tr.Set(fdb.Key(k), nil)
	return nil
}

// indexItem sets the TTL entry of a stored item (backfill), if it has one.
func indexItem(tr fdb.Transaction, t *catalog.Table, item types.Item, now time.Time) error {
	exp, ok := itemExpiry(item, t.TTL.AttributeName)
	if !ok || tooOld(exp, now) {
		return nil
	}
	return setEntry(tr, t, types.KeyOf(item, t.KeySchema), exp)
}
