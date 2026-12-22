package server

import (
	"context"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/txn"
)

// TransactWriteItems and TransactGetItems (package txn). TransactGetItems
// decodes with Typed's rules: DynamoDB validates attribute values before
// anything else (protocol/testdata/local_av_precedence.json);
// TransactWriteItems validates them entry by entry (txn.MemberFaults). TransactWriteItems also
// hashes the raw body for ClientRequestToken (txn.RequestHash).
func init() {
	RegisterFeature(Feature{Name: "transact", Order: OrderTransact, Setup: func(s *Server) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		x, err := txn.New(ctx, s.Engine)
		if err != nil {
			return err
		}
		s.Handle("TransactWriteItems", func(ctx context.Context, req *protocol.Request) (any, error) {
			in := new(api.TransactWriteItemsInput)
			if err := protocol.Unmarshal(req.Body, in); err != nil {
				// An invalid attribute value is reported at its entry's
				// turn (txn.MemberFaults).
				if !protocol.IsError(err, "ValidationException") {
					return nil, err
				}
				faults, ok := txn.MemberFaults(req.Body)
				if !ok {
					return nil, err
				}
				hash, herr := txn.RequestHash(req.Body)
				if herr != nil {
					return nil, err
				}
				return x.TransactWriteItemsFaults(ctx, in, hash, faults, err)
			}
			hash, err := txn.RequestHash(req.Body)
			if err != nil {
				hash = nil // decoded fine above; fall back to the decoded input
			}
			return x.TransactWriteItems(ctx, in, hash)
		})
		s.Handle("TransactGetItems", protocol.Typed(x.TransactGetItems))
		s.Jobs.Register(txn.KindTokenGC, x.GCHandler())
		s.Jobs.Schedule(jobs.Schedule{Kind: txn.KindTokenGC, Every: txn.TokenGCEvery})
		return nil
	}})
}
