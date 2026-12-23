package globaltables

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/subspace"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// The anti-replay record of the inter-region API (peer.go): one key per
// accepted request, ("nonce", date, caller, nonce) in the directory
// "globaltables" of the region's own cell, so that every pod of the
// region refuses a request another pod already ran. A key is useful while
// its date is acceptable (±maxSkew); keys dated more than 2·maxSkew ago
// are cleared (at most every sweepEvery per process), the margin covering
// clock differences between the region's pods (they must stay within
// maxSkew of each other, as the regions do).

const sweepEvery = 10 * time.Second

type nonceStore struct {
	mu        sync.Mutex
	space     subspace.Subspace // nil until opened
	db        *fdbx.DB
	lastSweep time.Time
}

// open returns the database and subspace of the record (the regional
// cell's), opening them on first use.
func (n *nonceStore) open(ctx context.Context, s *Service) (*fdbx.DB, subspace.Subspace, bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.space == nil {
		c := s.cell(Regional)
		if c == nil {
			return nil, nil, false, errors.New("globaltables: no regional cell")
		}
		dir, err := c.cat.DB().Dir(ctx, "globaltables")
		if err != nil {
			return nil, nil, false, err
		}
		n.db, n.space = c.cat.DB(), dir.Sub("nonce")
	}
	now := s.cfg.Now()
	sweep := now.Sub(n.lastSweep) >= sweepEvery
	if sweep {
		n.lastSweep = now
	}
	return n.db, n.space, sweep, nil
}

// record stores the nonce of a verified request of caller dated sec;
// false when it was already there (a replay).
func (n *nonceStore) record(ctx context.Context, s *Service, caller string, sec int64, nonce string) (bool, error) {
	db, sp, sweep, err := n.open(ctx, s)
	if err != nil {
		return false, err
	}
	// A token of this call, so that a commit retried after an unknown
	// result (the key then present, with this token) is not a replay.
	var token [8]byte
	if _, err := rand.Read(token[:]); err != nil {
		return false, err
	}
	cutoff := s.cfg.Now().Add(-2 * maxSkew).Unix()
	return fdbx.Run(ctx, db, func(tr fdb.Transaction) (bool, error) {
		k := sp.Pack(tuple.Tuple{sec, caller, nonce})
		v, err := tr.Get(k).Get()
		if err != nil {
			return false, err
		}
		if v != nil {
			return bytes.Equal(v, token[:]), nil
		}
		tr.Set(k, token[:])
		if sweep {
			tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(sp.Bytes()), End: sp.Pack(tuple.Tuple{cutoff})})
		}
		return true, nil
	})
}
