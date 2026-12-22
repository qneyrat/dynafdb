package server

import (
	"context"
	"time"

	"github.com/qneyrat/dynafdb/internal/partiql/exec"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/txn"
)

// OrderPartiQL is the setup order of the PartiQL feature (after the
// transactions it builds on; it registers no hook).
const OrderPartiQL = 55

// ExecuteStatement, BatchExecuteStatement and ExecuteTransaction (packages
// partiql and partiql/exec). Requests decode with Typed's rules: attribute
// values (Parameters) are validated before anything else.
func init() {
	RegisterFeature(Feature{Name: "partiql", Order: OrderPartiQL, Setup: func(s *Server) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		tx, err := txn.New(ctx, s.Engine)
		if err != nil {
			return err
		}
		x := &exec.Executor{Engine: s.Engine, Txn: tx}
		s.Handle("ExecuteStatement", protocol.Typed(x.ExecuteStatement))
		s.Handle("BatchExecuteStatement", protocol.Typed(x.BatchExecuteStatement))
		s.Handle("ExecuteTransaction", protocol.Typed(x.ExecuteTransaction))
		return nil
	}})
}
