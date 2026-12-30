package streams

import (
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// checkARNShape answers ValidationException "Invalid StreamArn" for a
// StreamArn (DescribeStream, GetShardIterator) or ExclusiveStartStreamArn
// (ListStreams) of 37 to 1024 characters that is not a stream ARN of this
// deployment's partition, service and region: not six ':' fields, an empty
// or other partition, a service other than "dynamodb" (case counts), an
// empty or other region, an empty account, a resource other than
// "table/<name>/stream/<label>". Amazon DynamoDB answers so (measured by the
// ExtendDB suite: tests/test_stream_arn_scope.py,
// tests/python/test_list_streams_start_arn.py; the Alternator suite expects
// a ValidationException for a malformed ARN from anything but DynamoDB
// Local). DynamoDB Local answers ResourceNotFoundException (DescribeStream,
// GetShardIterator) or an empty list (ListStreams); shorter values keep
// Local's answers, which the real service gives a length error (in place for
// ListStreams only). An account that is not 12 digits is an
// AccessDeniedException, as on the service. Another account of 12 digits is
// not refused here (the service answers AccessDeniedException too; we answer
// as for a stream that does not exist, like DynamoDB Local).
//
// With scope false (ListStreams' ExclusiveStartStreamArn), only the shape
// counts: any partition, service, region and account, even empty, is
// accepted (same sources).
func (s *Service) checkARNShape(arn string, scope bool) error {
	if n := utf8.RuneCountInString(arn); n < 37 || n > 1024 {
		return nil
	}
	own := strings.SplitN(s.cat.TableARN(""), ":", 6)
	f := strings.SplitN(arn, ":", 6)
	if len(f) != 6 || len(own) != 6 || f[0] != "arn" {
		return validation(MsgInvalidStreamArn)
	}
	if scope && (f[1] != own[1] || f[2] != "dynamodb" || f[3] != own[3] || f[4] == "") {
		return validation(MsgInvalidStreamArn)
	}
	name, label, ok := strings.Cut(strings.TrimPrefix(f[5], "table/"), "/stream/")
	if !strings.HasPrefix(f[5], "table/") || !ok || name == "" || label == "" || strings.Contains(label, "/") || strings.Contains(name, "/") ||
		strings.ContainsFunc(name, unicode.IsControl) || strings.ContainsFunc(label, unicode.IsControl) {
		return validation(MsgInvalidStreamArn)
	}
	if scope && !catalog.ValidAccount(f[4]) {
		return protocol.NewAccessDeniedException(catalog.MsgAccessDenied)
	}
	return nil
}

// foreignARN reports whether an iterator starts with a stream ARN of another
// account: a table name of 3 characters or more and a label that is a date.
// The rest of the iterator does not count, nor its number of segments.
func (s *Service) foreignARN(it string) bool {
	arn, _, ok := strings.Cut(it, "|")
	if !ok || utf8.RuneCountInString(arn) < 37 || s.checkARNShape(arn, true) != nil {
		return false
	}
	f := strings.SplitN(arn, ":", 6)
	name, label, _ := strings.Cut(strings.TrimPrefix(f[5], "table/"), "/stream/")
	_, err := time.Parse(labelLayout, label)
	return f[4] != s.cat.Config().Account && err == nil && catalog.ValidTableName(name)
}
