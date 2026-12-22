package catalog

// An UpdateTable that changes the stream status must change nothing else of
// a few kinds. MsgStreamAndCapacity is DynamoDB Local's answer to a stream
// change beside a capacity change (ProvisionedThroughput, or another
// BillingMode); Amazon DynamoDB says "One or more parameter values were
// invalid: You cannot modify stream status while updating table IOPS"
// (ExtendDB suite, tests/python/test_stream_disable_fold.py, not verified).
// MsgStreamAndIndex is Amazon DynamoDB's answer to a stream change beside
// a GSI creation or deletion, after the index checks (same source, not
// verified); DynamoDB Local applies both changes. Both come after "Table
// already has an enabled stream" and "Table has no stream to disable".
const (
	MsgStreamAndCapacity = "Cannot change IOPS and Streams at the same time."
	MsgStreamAndIndex    = "One or more parameter values were invalid: You cannot create or delete index while changing stream status"
)
