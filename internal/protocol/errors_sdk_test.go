// Package protocol tests: every error constructor as the aws-sdk-go-v2
// DynamoDB client sees it (code, message, typed exception when modeled).
package protocol

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/smithy-go"
)

func TestE2EErrorConstructors(t *testing.T) {
	errs := []*Error{
		NewValidationException("v"), NewSerializationException("s"), NewUnknownOperationException(),
		NewAccessDeniedException(""), NewMissingAuthenticationTokenException(""), NewUnrecognizedClientException(""),
		NewInvalidSignatureException(""), NewIncompleteSignatureException(""), NewInternalFailure(""),
		NewThrottlingException(""), NewServiceUnavailable(""), NewInternalServerError(""),
		NewResourceNotFoundException(""), NewResourceInUseException(""), NewConditionalCheckFailedException("", nil),
		NewProvisionedThroughputExceededException(""), NewRequestLimitExceeded(""),
		NewTransactionCanceledException([]CancellationReason{{Code: "None"}}), NewTransactionConflictException(""),
		NewTransactionInProgressException(""), NewIdempotentParameterMismatchException(""),
		NewItemCollectionSizeLimitExceededException(""), NewLimitExceededException(""), NewExpiredIteratorException(""),
		NewTrimmedDataAccessException(""), NewBackupNotFoundException(""), NewBackupInUseException(""),
		NewTableNotFoundException(""), NewTableAlreadyExistsException(""), NewTableInUseException(""),
		NewPointInTimeRecoveryUnavailableException(""), NewContinuousBackupsUnavailableException(""),
		NewInvalidRestoreTimeException(""), NewGlobalTableNotFoundException(""), NewGlobalTableAlreadyExistsException(""),
		NewReplicaNotFoundException(""), NewReplicaAlreadyExistsException(""), NewIndexNotFoundException(""),
		NewExportNotFoundException(""), NewExportConflictException(""), NewInvalidExportTimeException(""),
		NewImportNotFoundException(""), NewImportConflictException(""), NewDuplicateItemException(""),
		NewPolicyNotFoundException(""), NewReplicatedWriteConflictException(""),
	}
	var current *Error
	s := NewServer(Config{Logger: quietLogger()})
	s.Register("DynamoDB_20120810.ListTables", func(context.Context, *Request) (any, error) { return nil, current })
	srv := httptest.NewServer(s)
	defer srv.Close()
	c := dynamodb.New(dynamodb.Options{
		Region: "us-east-1", BaseEndpoint: aws.String(srv.URL), HTTPClient: srv.Client(), RetryMaxAttempts: 1,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "x", SecretAccessKey: "x"}, nil
		}),
	})
	for _, e := range errs {
		t.Run(e.Name(), func(t *testing.T) {
			current = e
			_, err := c.ListTables(context.Background(), &dynamodb.ListTablesInput{})
			var ae smithy.APIError
			if !errors.As(err, &ae) {
				t.Fatalf("err = %v", err)
			}
			// Without message (as the real service sends UnknownOperationException)
			// the SDK makes one up.
			if ae.ErrorCode() != e.Name() || (e.Message != "" && ae.ErrorMessage() != e.Message) {
				t.Errorf("SDK sees %q %q, want %q %q", ae.ErrorCode(), ae.ErrorMessage(), e.Name(), e.Message)
			}
			var re interface{ HTTPStatusCode() int }
			if errors.As(err, &re) && re.HTTPStatusCode() != e.Status {
				t.Errorf("status %d, want %d", re.HTTPStatusCode(), e.Status)
			}
		})
	}
}
