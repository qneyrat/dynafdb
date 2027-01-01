package streams

import (
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Messages of DynamoDB Local (testdata/oracle.json), word for word, except
// where noted.
const (
	MsgInvalidStreamArn = "Invalid StreamArn"
	// MsgListStreamsTableName refuses a TableName, whatever is wrong with it
	// (Amazon DynamoDB, ExtendDB suite: tests/python/test_nul_arn_shapes.py).
	MsgListStreamsTableName   = "TableName must be at least 3 characters long and at most 255 characters long"
	MsgSeqNotAllowed          = "One or more parameter values were invalid: SequenceNumber should not be passed for this iterator type"
	MsgSeqNotInShard          = "Invalid SequenceNumber for the shard"
	MsgInvalidShardIterator   = "Invalid ShardIterator"
	MsgShardFilterAndStart    = "ShardFilter and ExclusiveStartShardId both should not be specified in the request."
	MsgListLimitMax           = "One or more parameter values were invalid: Limit cannot be greater than the maximum allowed size: 100"
	MsgDescribeLimitMax       = "One or more parameter values were invalid: Limit cannot be greater than the maximum: 100"
	MsgGetRecordsLimitMax     = "One or more parameter values were invalid: Limit should be less than or equal to 1000"
	MsgInvalidShardInIterator = "Invalid ShardId in ShardIterator"
)

// Messages of the service that DynamoDB Local words otherwise or does not
// have (ExtendDB suite: tests/test_streams_at_timestamp.py,
// tests/test_streams_sequence_number_form.py and
// tests/python/test_stream_disable_fold.py).
const (
	MsgSeqMissing          = "One or more parameter values were invalid: SequenceNumber cannot be null"
	MsgTimestampMissing    = "One or more parameter values were invalid: Valid timestamp must be provided when the iterator type is AT_TIMESTAMP"
	MsgTimestampNotAllowed = "One or more parameter values were invalid: Timestamp should not be passed for this iterator type"
	MsgTimestampFuture     = "One or more parameter values were invalid: Timestamp parameter cannot be greater than the current timestamp"
	MsgStreamDoesNotExist  = "Requested resource not found: Stream does not exist"
	MsgShardDoesNotExist   = "Requested resource not found: Shard does not exist"
	// MsgListStreamsStart, followed by the ARN, refuses a start stream of
	// another table than TableName.
	MsgListStreamsStart = "One or more parameter values were invalid: ExclusiveStartStreamArn provided is invalid: "
)

func validation(msg string) error { return protocol.NewValidationException(msg) }

func streamNotFound(arn string) error {
	return protocol.NewResourceNotFoundException("Requested resource not found: Stream: " + arn + " not found")
}

// expiredIterator is DynamoDB Local's ExpiredIteratorException: an empty
// message.
func expiredIterator() error {
	return &protocol.Error{Type: protocol.NSDynamoDB + "ExpiredIteratorException", Status: 400}
}

func trimmed() error { return protocol.NewTrimmedDataAccessException("") }

func protocol404(msg string) error { return protocol.NewResourceNotFoundException(msg) }
