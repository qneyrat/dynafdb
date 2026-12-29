package mrec

import (
	"context"
	"encoding/json"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// LinkInfo is what the tests see of a link.
type LinkInfo struct {
	Phase       string
	Pinned      bool
	FailedSince int64
	// Scan is where the backfill resumes (nil: from the first item).
	Scan []byte
}

// Links returns the links of table in r's region, by target.
func Links(ctx context.Context, r *Replicator, table string) (map[string]LinkInfo, error) {
	return fdbx.Read(ctx, r.cat.DB(), func(tr fdb.ReadTransaction) (map[string]LinkInfo, error) {
		t, err := r.cat.Lookup(tr, table)
		if err != nil || t == nil {
			return nil, err
		}
		ls, err := readLinks(tr, t)
		if err != nil {
			return nil, err
		}
		out := map[string]LinkInfo{}
		for k, l := range ls {
			out[k] = LinkInfo{Phase: l.Phase, Pinned: l.Pinned, FailedSince: l.FailedSince, Scan: l.Scan}
		}
		return out, nil
	})
}

// OutboxLen counts the outbox entries of table in r's region.
func OutboxLen(ctx context.Context, r *Replicator, table string) (int, error) {
	return fdbx.Read(ctx, r.cat.DB(), func(tr fdb.ReadTransaction) (int, error) {
		t, err := r.cat.Lookup(tr, table)
		if err != nil || t == nil {
			return 0, err
		}
		kvs, err := tr.GetRange(outboxRange(t), fdb.RangeOptions{}).GetSliceWithError()
		return len(kvs), err
	})
}

// Pin runs the mrec-link operation in r's region, as a peer creating a
// replica of table in target would.
func Pin(ctx context.Context, r *Replicator, table, group, target string) error {
	body, err := json.Marshal(linkRequest{Table: table, Group: group, Target: target})
	if err != nil {
		return err
	}
	_, err = r.serveLink(ctx, "test", body)
	return err
}
