package placement

import (
	"context"
	"time"

	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/streams"
)

// handlerFor is the routing of one operation (target).
func (r *Router) handlerFor(target string) protocol.Handler {
	op := target
	svc := protocol.ServiceDynamoDB
	switch {
	case len(target) > len(protocol.TargetPrefixDynamoDB) && target[:len(protocol.TargetPrefixDynamoDB)] == protocol.TargetPrefixDynamoDB:
		op = target[len(protocol.TargetPrefixDynamoDB):]
	case len(target) > len(protocol.TargetPrefixStreams) && target[:len(protocol.TargetPrefixStreams)] == protocol.TargetPrefixStreams:
		op, svc = target[len(protocol.TargetPrefixStreams):], protocol.ServiceStreams
	}
	if svc == protocol.ServiceStreams {
		switch op {
		case "ListStreams":
			return r.listStreams
		case "DescribeStream", "GetShardIterator":
			return r.fallback(func(x refs) string { return tableFromARN(str(x.StreamArn)) }, notFoundNamed("ResourceNotFoundException"))
		case "GetRecords":
			return r.fallback(iteratorTable, invalidIterator)
		}
		return r.dispatchDefault
	}
	switch op {
	// Live table operations, by TableName (a table ARN is accepted).
	case "PutItem", "GetItem", "UpdateItem", "DeleteItem", "Query", "Scan",
		"DescribeTable", "UpdateTable", "UpdateTimeToLive", "DescribeTimeToLive",
		"CreateBackup", "DescribeContinuousBackups", "UpdateContinuousBackups",
		"DescribeKinesisStreamingDestination", "EnableKinesisStreamingDestination",
		"DisableKinesisStreamingDestination", "UpdateKinesisStreamingDestination",
		"DescribeContributorInsights", "UpdateContributorInsights",
		"DescribeTableReplicaAutoScaling", "UpdateTableReplicaAutoScaling":
		return r.single(func(x refs) string { return tableOf(str(x.TableName)) })
	case "TagResource", "UntagResource", "ListTagsOfResource",
		"GetResourcePolicy", "PutResourcePolicy", "DeleteResourcePolicy":
		return r.single(func(x refs) string { return tableFromARN(str(x.ResourceArn)) })
	case "ExportTableToPointInTime":
		return r.single(func(x refs) string { return tableFromARN(str(x.TableArn)) })
	case "DeleteTable":
		return r.deleteTable

	// Table creations: the name is bound in the directory first.
	case "CreateTable":
		return r.createTable(func(x refs) string { return str(x.TableName) })
	case "ImportTable":
		return r.createTable(func(x refs) string {
			if x.TableCreationParameters == nil {
				return ""
			}
			return str(x.TableCreationParameters.TableName)
		})
	case "RestoreTableFromBackup":
		return r.restoreFromBackup
	case "RestoreTableToPointInTime":
		return r.restoreToPointInTime

	// Resources that outlive their table: the cell of the table named in
	// the ARN first, then the other cells.
	case "DescribeBackup", "DeleteBackup":
		return r.fallback(func(x refs) string { return tableFromARN(str(x.BackupArn)) }, notFoundNamed("BackupNotFoundException", "ResourceNotFoundException"))
	case "DescribeExport":
		return r.fallback(func(x refs) string { return tableFromARN(str(x.ExportArn)) }, notFoundNamed("ExportNotFoundException", "ResourceNotFoundException"))
	case "DescribeImport":
		return r.fallback(func(x refs) string { return tableFromARN(str(x.ImportArn)) }, notFoundNamed("ImportNotFoundException", "ResourceNotFoundException"))

	// Several tables.
	case "BatchGetItem", "BatchWriteItem":
		return r.batch
	case "TransactWriteItems", "TransactGetItems":
		return r.transact(transactTables)
	case "ExecuteStatement":
		return r.single(func(x refs) string { return statementTable(str(x.Statement)) })
	case "ExecuteTransaction":
		return r.transact(transactionStatementTables)
	case "BatchExecuteStatement":
		return r.batchStatements

	// Listings merged over every cell.
	case "ListTables":
		return r.listTables
	case "ListBackups":
		return r.listBackups
	case "ListExports":
		return r.listExports
	case "ListImports":
		return r.listImports
	}
	// No table: DescribeLimits, DescribeEndpoints, global tables, and the
	// operations without a handler (UnknownOperationException).
	return r.dispatchDefault
}

// single routes an operation on one live table.
func (r *Router) single(table func(refs) string) protocol.Handler {
	return func(ctx context.Context, req *protocol.Request) (any, error) {
		name := table(readRefs(req.Body))
		if name == "" {
			return r.dispatchDefault(ctx, req)
		}
		out, err, _ := r.routeOne(ctx, req, name)
		return out, err
	}
}

// fallback routes an operation on a resource that may outlive its table
// (stream, backup, export, import): to the cell of the table named in its
// ARN first; when that cell does not know the resource (notFound), to the
// other cells in order. The first answer that is not notFound wins; when
// every cell refuses, the first refusal is sent.
func (r *Router) fallback(table func(refs) string, notFound func(error) bool) protocol.Handler {
	return func(ctx context.Context, req *protocol.Request) (any, error) {
		name := table(readRefs(req.Body))
		deadline := time.Now().Add(r.budget())
		wait := 5 * time.Millisecond
		for {
			first := r.cells[0]
			if name != "" {
				e, err := r.locate(ctx, name)
				if err != nil {
					return nil, r.mapErr(err)
				}
				if c, err := r.cellOf(e); err == nil {
					first = c
				}
			}
			out, err := first.srv.Dispatch(ctx, req)
			if !notFound(err) {
				return out, err
			}
			for _, c := range r.cells {
				if c == first {
					continue
				}
				o2, e2 := c.srv.Dispatch(ctx, req)
				if !notFound(e2) {
					return o2, e2
				}
			}
			// During a move the table is in no cell for a moment (its
			// stream with it): wait for the move, within the budget.
			if name == "" || !r.waitMoving(ctx, []string{name}, true, &wait, deadline) {
				return out, err
			}
		}
	}
}

func notFoundNamed(names ...string) func(error) bool {
	return func(err error) bool {
		pe, ok := protocol.AsError(err)
		if !ok {
			return false
		}
		for _, n := range names {
			if pe.Name() == n {
				return true
			}
		}
		return false
	}
}

// invalidIterator: a shard iterator signed by another cell (or a stream
// this cell does not have).
func invalidIterator(err error) bool {
	pe, ok := protocol.AsError(err)
	if !ok {
		return false
	}
	return pe.Name() == "ResourceNotFoundException" ||
		pe.Name() == "ValidationException" && pe.Message == streams.MsgInvalidShardIterator
}

// iteratorTable is the table of a shard iterator "<stream ARN>|1|<...>".
func iteratorTable(x refs) string {
	it := str(x.ShardIterator)
	for i := 0; i < len(it); i++ {
		if it[i] == '|' {
			return tableFromARN(it[:i])
		}
	}
	return tableFromARN(it)
}
