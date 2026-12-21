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

// Parallel scan messages (DynamoDB Local).
const (
	MsgSegmentWithoutTotal = "If segment is specified, total segment must also be specified"
	MsgTotalWithoutSegment = "If total segments is specified, a particular segment must also be specified for this request"
	msgSegmentRange        = "1 validation error detected: Value '%d' at 'segment' failed to satisfy constraint: Member must have value less than or equal to %d"
	msgTotalSegmentsRange  = "1 validation error detected: Value '%d' at 'totalSegments' failed to satisfy constraint: Member must have value less than or equal to %d"
)

// Scan implements the Scan operation: one page, read in its own snapshot
// transaction.
func (e *Engine) Scan(ctx context.Context, in *api.ScanInput) (*api.ScanOutput, error) {
	t, err := e.TableForRequest(ctx, in.TableName)
	if err != nil {
		return nil, err
	}
	s, err := e.prepareScan(t, in)
	if err != nil {
		return nil, err
	}
	pg, err := e.readPage(ctx, s)
	if err != nil {
		return nil, err
	}
	capacity.Record(ctx, capacity.Read, pg.consumed)
	return &api.ScanOutput{Items: pg.items, Count: int32(pg.count), ScannedCount: int32(pg.scanned),
		LastEvaluatedKey: pg.lek, ConsumedCapacity: readCapacity(pg.consumed, in.ReturnConsumedCapacity)}, nil
}

// PrecheckScan runs the checks DynamoDB makes before it rejects an invalid
// attribute value (protocol.TypedPrecheck): TableName, the table,
// IndexName, ConsistentRead on a GSI and Limit.
func (e *Engine) PrecheckScan(ctx context.Context, in *api.ScanInput) error {
	t, err := e.TableForRequest(ctx, in.TableName)
	if err != nil {
		return err
	}
	_, _, _, err = scanHead(t, true, in)
	return err
}

// checkSegments validates Segment and TotalSegments.
func checkSegments(seg, total *int32) error {
	switch {
	case seg == nil && total == nil:
		return nil
	case total == nil:
		return validation(MsgSegmentWithoutTotal)
	case seg == nil:
		return validation(MsgTotalWithoutSegment)
	}
	if *seg < 0 || *seg >= *total {
		return validation(fmt.Sprintf(msgSegmentRange, *seg, int64(*total)-1))
	}
	if *total > keys.MaxTotalSegments {
		return validation(fmt.Sprintf(msgTotalSegmentsRange, *total, keys.MaxTotalSegments))
	}
	return nil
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

// prepareScan validates a Scan in DynamoDB's order (testdata/oracle_read.json).
// scanHead runs the checks of a Scan up to the placeholder maps: they come
// before attribute values are validated (PrecheckScan) and start
// prepareScan.
func scanHead(t *catalog.Table, pre bool, in *api.ScanInput) (*readParams, *catalog.Index, *expr.Env, error) {
	ix, err := lookupIndex(t, in.IndexName)
	if err != nil {
		return nil, nil, nil, err
	}
	p := &readParams{t: t, ix: ix, sel: in.Select, attrs: in.AttributesToGet, projection: in.ProjectionExpression,
		consistent: in.ConsistentRead != nil && *in.ConsistentRead}
	if ix != nil && ix.Global && p.consistent {
		return nil, nil, nil, validation(MsgConsistentGSI)
	}
	if in.ProjectionExpression == nil && in.FilterExpression == nil && len(in.ExpressionAttributeNames) > 0 {
		return nil, nil, nil, validation(MsgNamesWithoutExpr)
	}
	if in.FilterExpression == nil && len(in.ExpressionAttributeValues) > 0 {
		return nil, nil, nil, validation(MsgValuesWithoutScan)
	}
	if in.Limit != nil && *in.Limit < 1 {
		return nil, nil, nil, validation(MsgLimit)
	}
	if len(in.AttributesToGet) > 0 {
		p.legacyNames = append(p.legacyNames, "AttributesToGet")
	}
	if in.ScanFilter != nil {
		p.legacyNames = append(p.legacyNames, "ScanFilter")
	}
	if in.ConditionalOperator != nil {
		p.legacyNames = append(p.legacyNames, "ConditionalOperator")
	}
	if in.ProjectionExpression != nil {
		p.exprNames = append(p.exprNames, "ProjectionExpression")
	}
	if in.FilterExpression != nil {
		p.exprNames = append(p.exprNames, "FilterExpression")
	}
	if err := p.mixing(); err != nil {
		return nil, nil, nil, err
	}
	env := newEnv(in.ExpressionAttributeNames, in.ExpressionAttributeValues)
	if len(p.exprNames) > 0 {
		validate := env.Validate
		if pre {
			validate = env.ValidateKeys // names are checked after the values
		}
		if err := validate(); err != nil {
			return nil, nil, nil, clientError(err)
		}
		if env.ValuesSize() > expr.MaxValuesSize {
			return nil, nil, nil, validation(MsgValuesTooLarge)
		}
	}
	return p, ix, env, nil
}

func (e *Engine) prepareScan(t *catalog.Table, in *api.ScanInput) (*readSpec, error) {
	p, ix, env, err := scanHead(t, false, in)
	if err != nil {
		return nil, err
	}
	var filter expr.Condition
	if in.FilterExpression != nil {
		if filter, err = expr.ParseFilter(*in.FilterExpression, env); err != nil {
			return nil, clientError(err)
		}
		if env.ResolvedSize(*in.FilterExpression) > expr.MaxResolvedSize {
			return nil, validation(MsgFilterTooLarge)
		}
	} else if filter, err = legacyFilter(in.ScanFilter, in.ConditionalOperator); err != nil {
		return nil, err
	}
	proj, projPaths, err := parseReadProjection(in.ProjectionExpression, in.AttributesToGet, env)
	if err != nil {
		return nil, err
	}
	if err := env.CheckUnused(); err != nil {
		return nil, clientError(err)
	}
	if in.ExclusiveStartKey != nil {
		if err := startKey(in.ExclusiveStartKey, t, ix); err != nil {
			return nil, err
		}
	}
	sel, err := p.checkSelect()
	if err != nil {
		return nil, err
	}
	if err := checkSegments(in.Segment, in.TotalSegments); err != nil {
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
			return nil, validation(MsgStartKeySegment)
		}
	}
	var ixKS []types.KeySchema
	if ix != nil {
		ixKS = indexKeySchemas(ix)
	}
	if in.FilterExpression != nil {
		if err := checkKeyPaths(filter, t, ixKS); err != nil {
			return nil, clientError(err)
		}
	}
	if in.ProjectionExpression != nil {
		if err := checkKeyPaths(&expr.Projection{Paths: projPaths}, t, ixKS); err != nil {
			return nil, clientError(err)
		}
	}
	projNames := projectionNames(projPaths)
	if err := checkProjected(t, ix, projNames); err != nil {
		return nil, err
	}
	s := &readSpec{t: t, ix: ix, consistent: p.consistent, filter: filter, proj: proj, count: sel == selectCount,
		ixPaths: indexPaths(t, ix), fetch: lsiFetch(t, ix, sel, projNames)}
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
