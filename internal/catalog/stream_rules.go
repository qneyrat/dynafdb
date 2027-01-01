package catalog

// An UpdateTable that changes the stream status must change nothing else of
// a few kinds (ExtendDB suite, tests/python/test_stream_disable_fold.py).
// MsgStreamAndCapacity answers a stream change beside a capacity change
// (ProvisionedThroughput, or another BillingMode), after "Table already has
// an enabled stream" and "Table has no stream to disable".
// MsgStreamAndIndex answers a stream change beside a GSI creation or
// deletion, before the table is read; DynamoDB Local applies both.
const (
	MsgStreamAndCapacity = "One or more parameter values were invalid: You cannot modify stream status while updating table IOPS"
	MsgStreamAndIndex    = "One or more parameter values were invalid: You cannot create or delete index while changing stream status"
)
