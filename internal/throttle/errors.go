package throttle

import (
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Messages of the throttling errors. DynamoDB Local never throttles, so
// none of them is produced by the oracle; the sources are given for each.
const (
	// MsgTable: provisioned table (ProvisionedThroughputExceededException,
	// TransactionCanceledException reason ProvisionedThroughputExceeded).
	// Byte for byte the string of DynamoDB Local's ErrorFactory
	// (PROVISIONED_THROUGHPUT_EXCEEDED, length-prefixed, no final period);
	// the AWS documentation of TransactionCanceledException prints it with
	// a final period. Not verified on the real service.
	MsgTable = "The level of configured provisioned throughput for the table was exceeded. Consider increasing your provisioning level with the UpdateTable API"
	// MsgIndexWrite: a write refused because a provisioned GSI of the table
	// is out of capacity. DynamoDB Local's ErrorFactory
	// (GSI_PROVISIONED_THROUGHPUT_EXCEEDED), same remark.
	MsgIndexWrite = "The level of configured provisioned throughput for one or more global secondary indexes of the table was exceeded. Consider increasing your provisioning level for the under-provisioned global secondary indexes with the UpdateTable API"
	// MsgIndexRead: a Query or Scan of a provisioned GSI out of capacity.
	// The example of the AWS guide "Diagnosing throttling" (errorMessage of
	// an index throttling); not verified.
	MsgIndexRead = "The level of configured provisioned throughput for the index was exceeded"
	// MsgMaxOnDemand: an on-demand table or GSI above its
	// OnDemandThroughput (ThrottlingException). Example 2 of the AWS guide
	// "Diagnosing throttling"; not verified.
	MsgMaxOnDemand = "Throughput exceeds the maximum OnDemandThroughput configured on table or index"
	// MsgAccount: an on-demand table above the per-table account quota
	// (ThrottlingException, reason ...AccountLimitExceeded). The AWS guide
	// gives no message; this is the ThrottlingException description of
	// DynamoDB Local's AmazonServiceExceptionType. Not verified.
	MsgAccount = "Rate of requests exceeds the allowed throughput."
)

// Limit types of a ThrottlingReason (ResourceType + OperationType +
// LimitType, AWS API reference).
const (
	limitProvisioned = "ProvisionedThroughputExceeded"
	limitMaxOnDemand = "MaxOnDemandThroughputExceeded"
	limitAccount     = "AccountLimitExceeded"
)

// Reason is one ThrottlingReason of a throttling error.
type Reason struct {
	Reason   string `json:"reason"`
	Resource string `json:"resource"`
}

// refusal describes why a resource refused a request.
type refusal struct {
	limit    string // limit* constant
	kind     capacity.Kind
	index    string // GSI name; "" for the table (and the account quota)
	tableARN string
}

func (r refusal) reason() Reason {
	res, arn := "Table", r.tableARN
	if r.index != "" {
		res, arn = "Index", r.tableARN+"/index/"+r.index
	}
	op := "Read"
	if r.kind == capacity.Write {
		op = "Write"
	}
	return Reason{Reason: res + op + r.limit, Resource: arn}
}

func (r refusal) message() string {
	switch {
	case r.limit == limitMaxOnDemand:
		return MsgMaxOnDemand
	case r.limit == limitAccount:
		return MsgAccount
	case r.index != "" && r.kind == capacity.Write:
		return MsgIndexWrite
	case r.index != "":
		return MsgIndexRead
	}
	return MsgTable
}

// err is the error of a refused single-table or batch request:
// ProvisionedThroughputExceededException (provisioned table or GSI, member
// ThrottlingReasons) or ThrottlingException (on-demand maximum or account
// quota, member throttlingReasons, as the service model spells them).
func (r refusal) err() *protocol.Error {
	reasons := []Reason{r.reason()}
	if r.limit == limitProvisioned {
		return protocol.NewProvisionedThroughputExceededException(r.message()).With("ThrottlingReasons", reasons)
	}
	return protocol.NewThrottlingException(r.message()).With("throttlingReasons", reasons)
}

// cancelReason is the CancellationReason of a transaction item on a
// refused table: ProvisionedThroughputExceeded for provisioned capacity,
// ThrottlingError otherwise (codes of the TransactionCanceledException
// documentation).
func (r refusal) cancelReason() protocol.CancellationReason {
	if r.limit == limitProvisioned {
		return protocol.CancellationReason{Code: "ProvisionedThroughputExceeded", Message: r.message()}
	}
	return protocol.CancellationReason{Code: "ThrottlingError", Message: r.message()}
}
