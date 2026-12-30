package engine

import (
	"context"
	"fmt"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Parallel scan messages (the service, measured by the ExtendDB suite).
const (
	MsgSegmentWithoutTotal = "The TotalSegments parameter is required but was not present in the request when Segment parameter is present"
	MsgTotalWithoutSegment = "The Segment parameter is required but was not present in the request when parameter TotalSegments is present"
	MsgSegmentRange        = "The Segment parameter is zero-based and must be less than parameter TotalSegments"
)

// Scan implements the Scan operation: one page, read in its own snapshot
// transaction.
func (e *Engine) Scan(ctx context.Context, in *api.ScanInput) (*api.ScanOutput, error) {
	t, r, err := e.readTable(ctx, in.TableName, scanMembers(in))
	if err != nil {
		return nil, err
	}
	s, err := bindScan(t, in, r)
	if err != nil {
		return nil, err
	}
	pg, err := e.readPage(ctx, s)
	if err != nil {
		return nil, err
	}
	capacity.Record(ctx, capacity.Read, pg.consumed)
	return &api.ScanOutput{Items: pg.items, Count: int32(pg.count), ScannedCount: int32(pg.scanned),
		LastEvaluatedKey: pg.lek, ConsumedCapacity: ConsumedCapacity(pg.consumed, in.ReturnConsumedCapacity)}, nil
}

// scanSpace returns the hashed key space a Scan reads.
func scanSpace(t *catalog.Table, ix *catalog.Index) []byte {
	switch {
	case ix == nil:
		return keys.ItemSpace(t.Prefix)
	case ix.Global:
		return keys.GSISpace(t.Prefix, ix.Num)
	}
	return keys.LSISpace(t.Prefix, ix.Num)
}

// bindScan checks a parsed Scan against its table: index, ConsistentRead on a
// GSI, nested paths into keys (projection, then filter), start key, Select on
// the index, start key of another segment, attributes the index does not
// project.
func bindScan(t *catalog.Table, in *api.ScanInput, r *readRequest) (*readSpec, error) {
	ix, err := lookupIndex(t, in.IndexName)
	if err != nil {
		return nil, err
	}
	if ix != nil && ix.Global && r.consistent {
		return nil, validation(MsgConsistentGSI)
	}
	if in.ProjectionExpression != nil {
		if err := checkReadPaths(&expr.Projection{Paths: r.projPaths}, t, ix); err != nil {
			return nil, err
		}
	}
	if in.FilterExpression != nil {
		if err := checkReadPaths(r.filterCond, t, ix); err != nil {
			return nil, err
		}
	}
	if in.ExclusiveStartKey != nil {
		if err := startKey(in.ExclusiveStartKey, t, ix, true); err != nil {
			return nil, err
		}
	}
	if err := r.checkSelectIndex(ix); err != nil {
		return nil, err
	}
	seg, total := 0, 1
	if in.Segment != nil {
		seg, total = int(*in.Segment), int(*in.TotalSegments)
	}
	if in.ExclusiveStartKey != nil && total > 1 {
		// The hashed partition of the space read: the table's or LSI's
		// partition key, or every HASH attribute of a GSI.
		var hash []types.AV
		if ix != nil && ix.Global {
			for _, a := range ix.HashAttrs() {
				hash = append(hash, in.ExclusiveStartKey[a.Name])
			}
		} else {
			hash = []types.AV{in.ExclusiveStartKey[t.KeySchema.PartitionKey]}
		}
		h, err := keys.MultiHash32(hash)
		if err != nil {
			return nil, clientError(err)
		}
		if keys.SegmentOf(h, total) != seg {
			return nil, validation(fmt.Sprintf(MsgStartKeySegment, total, seg))
		}
	}
	projNames := projectionNames(r.projPaths)
	if err := checkProjected(t, ix, projNames); err != nil {
		return nil, err
	}
	s := &readSpec{t: t, ix: ix, consistent: r.consistent, filter: r.filterCond, proj: r.proj, count: r.selected == selectCount,
		ixPaths: indexPaths(t, ix), fetch: lsiFetch(t, ix, r.selected, projNames)}
	if in.Limit != nil {
		s.limit = int(*in.Limit)
	}
	if s.begin, s.end, err = keys.SpaceSegmentRange(scanSpace(t, ix), seg, total); err != nil {
		return nil, err
	}
	if err := applyStart(s, in.ExclusiveStartKey); err != nil {
		return nil, clientError(err)
	}
	return s, nil
}
