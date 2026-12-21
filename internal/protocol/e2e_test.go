// Package protocol tests: end to end with the aws-sdk-go-v2 DynamoDB client
// over a real HTTP server, SigV4 on.
package protocol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/logging"

	"github.com/qneyrat/dynafdb/internal/sigv4"
)

const (
	e2eAK     = "AKIDE2E"
	e2eSecret = "e2e-secret"
)

type e2eListTablesIn struct {
	Limit *int `json:"Limit"`
}

func e2eServer(t *testing.T, wrap func(http.Handler) http.Handler) (*httptest.Server, *recMetrics) {
	t.Helper()
	m := &recMetrics{}
	s := NewServer(Config{
		Auth:    &sigv4.Verifier{Store: sigv4.StaticStore{e2eAK: {Secret: e2eSecret, Principal: sigv4.Principal{Name: "e2e"}}}, Region: "us-east-1"},
		Logger:  quietLogger(),
		Metrics: m,
	})
	s.Register("DynamoDB_20120810.ListTables", Typed(func(ctx context.Context, in *e2eListTablesIn) (map[string]any, error) {
		req, _ := RequestFromContext(ctx)
		if !req.Authenticated || req.Principal.Name != "e2e" || req.Principal.AccessKeyID != e2eAK {
			return nil, NewAccessDeniedException("no principal")
		}
		names := []string{"alpha", "beta", "gamma"}
		if in.Limit != nil && *in.Limit < len(names) {
			return map[string]any{"TableNames": names[:*in.Limit], "LastEvaluatedTableName": names[*in.Limit-1]}, nil
		}
		return map[string]any{"TableNames": names}, nil
	}))
	s.Register("DynamoDB_20120810.DescribeTable", func(context.Context, *Request) (any, error) {
		return nil, NewResourceNotFoundException("Requested resource not found: Table: nope not found")
	})
	s.Register("DynamoDB_20120810.PutItem", func(context.Context, *Request) (any, error) {
		return nil, NewConditionalCheckFailedException("", json.RawMessage(`{"pk":{"S":"a"},"v":{"N":"1"}}`))
	})
	s.Register("DynamoDB_20120810.TransactWriteItems", func(context.Context, *Request) (any, error) {
		return nil, NewTransactionCanceledException([]CancellationReason{
			{Code: "ConditionalCheckFailed", Message: MsgConditionalCheckFailed, Item: json.RawMessage(`{"pk":{"S":"a"}}`)},
			{Code: "None"},
		})
	})
	s.Register("DynamoDB_20120810.GetItem", func(context.Context, *Request) (any, error) {
		panic("handler bug")
	})
	var h http.Handler = s
	if wrap != nil {
		h = wrap(h)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, m
}

// warnLog records the SDK's warnings. With this SDK version a CRC32
// mismatch is only reported when the body is closed, as the warning
// "failed to close HTTP response body" (smithy-go CloseResponseBody).
type warnLog struct {
	mu   sync.Mutex
	msgs []string
}

func (l *warnLog) Logf(c logging.Classification, format string, v ...any) {
	if c != logging.Warn {
		return
	}
	l.mu.Lock()
	l.msgs = append(l.msgs, fmt.Sprintf(format, v...))
	l.mu.Unlock()
}

func (l *warnLog) all() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.msgs, "\n")
}

func e2eClient(srv *httptest.Server, secret string, logger ...logging.Logger) *dynamodb.Client {
	var lg logging.Logger = logging.Nop{}
	if len(logger) > 0 {
		lg = logger[0]
	}
	return dynamodb.New(dynamodb.Options{
		Logger:       lg,
		Region:       "us-east-1",
		BaseEndpoint: aws.String(srv.URL),
		HTTPClient:   srv.Client(),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: e2eAK, SecretAccessKey: secret, Source: "test"}, nil
		}),
		RetryMaxAttempts: 1,
	})
}

func TestE2ESDK(t *testing.T) {
	srv, m := e2eServer(t, nil)
	warns := &warnLog{}
	c := e2eClient(srv, e2eSecret, warns)
	ctx := context.Background()
	defer func() {
		if w := warns.all(); w != "" {
			t.Errorf("SDK warnings (CRC32 mismatch?): %s", w)
		}
	}()

	out, err := c.ListTables(ctx, &dynamodb.ListTablesInput{Limit: aws.Int32(2)})
	if err != nil {
		t.Fatalf("ListTables: %v", err)
	}
	if strings.Join(out.TableNames, ",") != "alpha,beta" || aws.ToString(out.LastEvaluatedTableName) != "beta" {
		t.Errorf("ListTables = %+v", out)
	}
	if l := m.last(); l.Operation != "ListTables" || l.Status != 200 {
		t.Errorf("metrics %+v", l)
	}

	_, err = c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("nope")})
	var rnf *ddbtypes.ResourceNotFoundException
	if !errors.As(err, &rnf) || rnf.ErrorMessage() != "Requested resource not found: Table: nope not found" {
		t.Errorf("DescribeTable error = %v", err)
	}

	_, err = c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("t1"), Item: map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "a"}}})
	var ccf *ddbtypes.ConditionalCheckFailedException
	if !errors.As(err, &ccf) || ccf.ErrorMessage() != MsgConditionalCheckFailed {
		t.Fatalf("PutItem error = %v", err)
	}
	if v, ok := ccf.Item["v"].(*ddbtypes.AttributeValueMemberN); !ok || v.Value != "1" {
		t.Errorf("CCF Item = %#v", ccf.Item)
	}

	_, err = c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{
		{ConditionCheck: &ddbtypes.ConditionCheck{TableName: aws.String("t1"), Key: map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "a"}}, ConditionExpression: aws.String("attribute_not_exists(pk)")}},
	}})
	var tce *ddbtypes.TransactionCanceledException
	if !errors.As(err, &tce) {
		t.Fatalf("TransactWriteItems error = %v", err)
	}
	if len(tce.CancellationReasons) != 2 || aws.ToString(tce.CancellationReasons[0].Code) != "ConditionalCheckFailed" ||
		aws.ToString(tce.CancellationReasons[1].Code) != "None" || tce.CancellationReasons[0].Item["pk"] == nil ||
		tce.ErrorMessage() != "Transaction cancelled, please refer cancellation reasons for specific reasons [ConditionalCheckFailed, None]" {
		t.Errorf("TransactionCanceledException = %+v", tce)
	}

	_, err = c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("t1"), Key: map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "a"}}})
	var ise *ddbtypes.InternalServerError
	if !errors.As(err, &ise) {
		t.Errorf("panic -> %v", err)
	}

	// Wrong secret: typed as a generic API error by the SDK.
	_, err = e2eClient(srv, "wrong").ListTables(ctx, &dynamodb.ListTablesInput{})
	var ae smithy.APIError
	if !errors.As(err, &ae) || ae.ErrorCode() != "InvalidSignatureException" || !strings.HasPrefix(ae.ErrorMessage(), "The request signature we calculated") {
		t.Errorf("wrong secret -> %v", err)
	}
}

// TestE2ECRC32Checked proves the SDK verifies x-amz-crc32, so the absence of
// warnings in TestE2ESDK means our CRC32 is right: a corrupted value is
// reported.
func TestE2ECRC32Checked(t *testing.T) {
	srv, _ := e2eServer(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(&crcCorrupter{ResponseWriter: w}, r)
		})
	})
	warns := &warnLog{}
	_, err := e2eClient(srv, e2eSecret, warns).ListTables(context.Background(), &dynamodb.ListTablesInput{})
	if err == nil && !strings.Contains(warns.all(), "failed to close HTTP response body") {
		t.Fatalf("corrupted crc32 went unnoticed (err %v, warnings %q)", err, warns.all())
	}
}

type crcCorrupter struct{ http.ResponseWriter }

func (c *crcCorrupter) WriteHeader(status int) {
	c.Header().Set("x-amz-crc32", "12345")
	c.ResponseWriter.WriteHeader(status)
}
