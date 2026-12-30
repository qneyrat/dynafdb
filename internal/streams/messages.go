package streams

import (
	"fmt"

	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Messages of DynamoDB Local (testdata/oracle.json), word for word, except
// where noted.
const (
	MsgInvalidStreamArn = "Invalid StreamArn"
	MsgNoShardID        = "No ShardId specified."
	// MsgListStreamsTableName refuses a TableName, whatever is wrong with it
	// (Amazon DynamoDB, ExtendDB suite: tests/python/test_nul_arn_shapes.py).
	MsgListStreamsTableName   = "TableName must be at least 3 characters long and at most 255 characters long"
	MsgStreamArnMissing       = "One or more parameter values were invalid: streamArn cannot be empty or null."
	MsgSeqNotAllowed          = "One or more parameter values were invalid: SequenceNumber should not be passed for this iterator type"
	MsgSeqMissing             = "One or more parameter values were invalid: Invalid SequenceNumber"
	MsgSeqNotInShard          = "Invalid SequenceNumber for the shard"
	MsgStreamDoesNotExist     = "Stream does not exist"
	MsgShardDoesNotExist      = "Shard does not exist"
	MsgInvalidShardIterator   = "Invalid ShardIterator"
	MsgShardFilterAndStart    = "ShardFilter and ExclusiveStartShardId both should not be specified in the request."
	MsgListLimitMax           = "One or more parameter values were invalid: Limit cannot be greater than the maximum allowed size: 100"
	MsgDescribeLimitMax       = "One or more parameter values were invalid: Limit cannot be greater than the maximum: 100"
	MsgGetRecordsLimitMax     = "One or more parameter values were invalid: Limit should be less than or equal to 1000"
	MsgShardFilterType        = "1 validation error detected: Value 'null' at 'shardFilter.type' failed to satisfy constraint: Member must be CHILD_SHARDS"
	MsgInvalidShardInIterator = "Invalid ShardId in ShardIterator"
)

func validation(msg string) error { return protocol.NewValidationException(msg) }

// limitMin is the "Member must have value greater than or equal to 1"
// message of a Limit below 1.
func limitMin(v int32) error {
	return validation(fmt.Sprintf("1 validation error detected: Value '%d' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1", v))
}

// lengthErr is the model length constraint message.
func lengthErr(v, member string, min bool, n int) error {
	cmp := "less than or equal to"
	if min {
		cmp = "greater than or equal to"
	}
	return validation(fmt.Sprintf("1 validation error detected: Value '%s' at '%s' failed to satisfy constraint: Member must have length %s %d", v, member, cmp, n))
}

// shardIteratorTypeErr is the model's answer to a missing or unknown
// ShardIteratorType (DynamoDB Local answers 500 InternalFailure; wording
// from the API model, unverified).
func shardIteratorTypeErr(v *string) error {
	if v == nil {
		return validation("1 validation error detected: Value null at 'shardIteratorType' failed to satisfy constraint: Member must not be null")
	}
	return validation(fmt.Sprintf("1 validation error detected: Value '%s' at 'shardIteratorType' failed to satisfy constraint: Member must satisfy enum value set: [TRIM_HORIZON, LATEST, AT_SEQUENCE_NUMBER, AFTER_SEQUENCE_NUMBER]", *v))
}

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
