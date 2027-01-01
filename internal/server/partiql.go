package server

import (
	"context"
	"slices"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/partiql/exec"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/txn"
	"github.com/qneyrat/dynafdb/internal/types"
)

// OrderPartiQL is the setup order of the PartiQL feature (after the
// transactions it builds on; it registers no hook).
const OrderPartiQL = 55

// ExecuteStatement, BatchExecuteStatement and ExecuteTransaction (packages
// partiql and partiql/exec). Requests decode with Typed's rules, but an
// invalid parameter only fails its statement (types.Refused).
func init() {
	RegisterFeature(Feature{Name: "partiql", Order: OrderPartiQL, Setup: func(s *Server) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		tx, err := txn.New(ctx, s.Engine)
		if err != nil {
			return err
		}
		x := &exec.Executor{Engine: s.Engine, Txn: tx}
		s.Handle("ExecuteStatement", textOrder(protocol.Typed(x.ExecuteStatement)))
		s.Handle("BatchExecuteStatement", textOrder(protocol.Typed(x.BatchExecuteStatement)))
		s.Handle("ExecuteTransaction", textOrder(protocol.Typed(x.ExecuteTransaction)))
		return nil
	}})
}

// textOrder lists the number sets of every item a PartiQL operation answers,
// those of a failed condition included, in the order of their text
// (types.TextOrder).
func textOrder(h protocol.Handler) protocol.Handler {
	return func(ctx context.Context, req *protocol.Request) (any, error) {
		out, err := h(ctx, req)
		if e, ok := protocol.AsError(err); ok {
			if it, ok := e.Extra["Item"].(types.Item); ok {
				err = e.With("Item", types.TextOrder(it))
			}
			if rs, ok := e.Extra["CancellationReasons"].([]protocol.CancellationReason); ok {
				rs = slices.Clone(rs)
				for i, r := range rs {
					if it, ok := r.Item.(types.Item); ok {
						rs[i].Item = types.TextOrder(it)
					}
				}
				err = e.With("CancellationReasons", rs)
			}
			return out, err
		}
		if err != nil { // out is a nil pointer of the output's type
			return nil, err
		}
		switch out := out.(type) {
		case *api.ExecuteStatementOutput:
			for i, it := range out.Items {
				out.Items[i] = types.TextOrder(it)
			}
		case *api.BatchExecuteStatementOutput:
			for i := range out.Responses {
				r := &out.Responses[i]
				r.Item = types.TextOrder(r.Item)
				if r.Error != nil {
					r.Error.Item = types.TextOrder(r.Error.Item)
				}
			}
		case *api.ExecuteTransactionOutput:
			for i := range out.Responses {
				out.Responses[i].Item = types.TextOrder(out.Responses[i].Item)
			}
		}
		return out, nil
	}
}
