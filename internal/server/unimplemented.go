package server

import (
	"context"
	"net/http"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Operations of the API model without a handler, with the part of the plan
// that owns each one. An operation stops being answered here as soon as a
// feature file registers its handler (query.go, batch.go, ...); its entry
// must then be removed from this list, which TestUnimplementedList checks.
//
// They are answered like DynamoDB Local answers the operations it does not
// implement: 400 UnknownOperationException "An unknown operation was
// requested." (observed for CreateBackup, DescribeContinuousBackups,
// ExportTableToPointInTime, DescribeGlobalTable, DescribeEndpoints...).
var plannedOwner = map[string]string{
	"CreateGlobalTable": "global tables (P6)", "DescribeGlobalTable": "global tables (P6)", "DescribeGlobalTableSettings": "global tables (P6)",
	"ListGlobalTables": "global tables (P6)", "UpdateGlobalTable": "global tables (P6)", "UpdateGlobalTableSettings": "global tables (P6)",
	"DescribeTableReplicaAutoScaling": "global tables (P6)", "UpdateTableReplicaAutoScaling": "global tables (P6)",
	"DescribeKinesisStreamingDestination": "out of scope", "EnableKinesisStreamingDestination": "out of scope",
	"DisableKinesisStreamingDestination": "out of scope", "UpdateKinesisStreamingDestination": "out of scope",
	"DescribeContributorInsights": "out of scope", "ListContributorInsights": "out of scope", "UpdateContributorInsights": "out of scope",
	"GetResourcePolicy": "out of scope", "PutResourcePolicy": "out of scope", "DeleteResourcePolicy": "out of scope",
}

// PlannedOwner returns the part of the plan that will implement an
// unimplemented operation ("" when unknown).
func PlannedOwner(op string) string { return plannedOwner[op] }

// unimplementedError is DynamoDB Local's answer to an operation it does not
// implement.
func unimplementedError() *protocol.Error {
	return &protocol.Error{Type: protocol.NSDynamoDB + "UnknownOperationException", Message: "An unknown operation was requested.", Status: http.StatusBadRequest}
}

func (s *Server) registerUnimplemented() {
	for _, op := range api.Operations() {
		t := op.Target()
		if s.registered[t] {
			continue
		}
		s.Proto.Register(t, s.intercepted(func(context.Context, *protocol.Request) (any, error) {
			return nil, unimplementedError()
		}))
	}
}
