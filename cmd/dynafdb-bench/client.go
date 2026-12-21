package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
)

// Item is one benchmark record: partition key "p<id/1000>", sort key id,
// fields field0..field9 (YCSB's fieldcount 10) and, for the GSI runs, the
// index key attributes g0..g<n-1>.
type Item struct {
	ID     int64
	Fields [numFields]string
	G      []string
}

const (
	numFields    = 10
	bucketSize   = 1000 // items per partition key (Query of workload E)
	defaultField = 92   // bytes per field: 10 fields + names + keys = ~1000 B (DynamoDB item size)
)

func pkOf(id int64) string { return fmt.Sprintf("p%07d", id/bucketSize) }

// Client is the subset of DynamoDB the workloads use. Every method is one
// request (no retry: the error is the server's answer).
type Client interface {
	Get(ctx context.Context, id int64) (found bool, err error)
	Update(ctx context.Context, id int64, field int, val string) error
	Put(ctx context.Context, it *Item) error
	Query(ctx context.Context, id int64, limit int) (int, error)
	Add(ctx context.Context, pk string, sk int64) error
	BatchPut(ctx context.Context, items []*Item) (unprocessed []*Item, err error)
}

// newHTTPClient keeps up to conns idle connections per endpoint, so that
// connection setup never shows in the latencies.
func newHTTPClient(conns int) *http.Client {
	tr := &http.Transport{
		Proxy:               nil,
		DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        conns * 4,
		MaxIdleConnsPerHost: conns,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}
	return &http.Client{Transport: tr, Timeout: 30 * time.Second}
}

// ---- aws-sdk-go-v2 ----

type sdkClient struct {
	c     *dynamodb.Client
	table *string
}

func newSDK(endpoint, table string, hc *http.Client) *sdkClient {
	c := dynamodb.New(dynamodb.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(endpoint),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "x", SecretAccessKey: "x", Source: "bench"}, nil
		}),
		Retryer:    aws.NopRetryer{},
		HTTPClient: hc,
	})
	return &sdkClient{c: c, table: aws.String(table)}
}

func avKey(id int64) map[string]ddb.AttributeValue {
	return map[string]ddb.AttributeValue{
		"pk": &ddb.AttributeValueMemberS{Value: pkOf(id)},
		"sk": &ddb.AttributeValueMemberN{Value: strconv.FormatInt(id, 10)},
	}
}

func avItem(it *Item) map[string]ddb.AttributeValue {
	m := avKey(it.ID)
	for i, f := range it.Fields {
		m[fieldName[i]] = &ddb.AttributeValueMemberS{Value: f}
	}
	for i, g := range it.G {
		m["g"+strconv.Itoa(i)] = &ddb.AttributeValueMemberS{Value: g}
	}
	return m
}

var fieldName = func() (n [numFields]string) {
	for i := range n {
		n[i] = "field" + strconv.Itoa(i)
	}
	return
}()

func (s *sdkClient) Get(ctx context.Context, id int64) (bool, error) {
	out, err := s.c.GetItem(ctx, &dynamodb.GetItemInput{TableName: s.table, Key: avKey(id)})
	if err != nil {
		return false, err
	}
	return out.Item != nil, nil
}

func (s *sdkClient) Update(ctx context.Context, id int64, field int, val string) error {
	_, err := s.c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: s.table, Key: avKey(id),
		UpdateExpression:          aws.String("SET #f = :v"),
		ExpressionAttributeNames:  map[string]string{"#f": fieldName[field]},
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":v": &ddb.AttributeValueMemberS{Value: val}}})
	return err
}

func (s *sdkClient) Put(ctx context.Context, it *Item) error {
	_, err := s.c.PutItem(ctx, &dynamodb.PutItemInput{TableName: s.table, Item: avItem(it)})
	return err
}

func (s *sdkClient) Query(ctx context.Context, id int64, limit int) (int, error) {
	out, err := s.c.Query(ctx, &dynamodb.QueryInput{TableName: s.table,
		KeyConditionExpression: aws.String("pk = :p AND sk >= :s"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{
			":p": &ddb.AttributeValueMemberS{Value: pkOf(id)},
			":s": &ddb.AttributeValueMemberN{Value: strconv.FormatInt(id, 10)}},
		Limit: aws.Int32(int32(limit))})
	if err != nil {
		return 0, err
	}
	return int(out.Count), nil
}

func (s *sdkClient) Add(ctx context.Context, pk string, sk int64) error {
	_, err := s.c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: s.table,
		Key: map[string]ddb.AttributeValue{
			"pk": &ddb.AttributeValueMemberS{Value: pk},
			"sk": &ddb.AttributeValueMemberN{Value: strconv.FormatInt(sk, 10)}},
		UpdateExpression:          aws.String("ADD c :one"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":one": &ddb.AttributeValueMemberN{Value: "1"}}})
	return err
}

func (s *sdkClient) BatchPut(ctx context.Context, items []*Item) ([]*Item, error) {
	reqs := make([]ddb.WriteRequest, len(items))
	byID := make(map[int64]*Item, len(items))
	for i, it := range items {
		reqs[i] = ddb.WriteRequest{PutRequest: &ddb.PutRequest{Item: avItem(it)}}
		byID[it.ID] = it
	}
	out, err := s.c.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddb.WriteRequest{*s.table: reqs}})
	if err != nil {
		return items, err
	}
	var left []*Item
	for _, wr := range out.UnprocessedItems[*s.table] {
		if wr.PutRequest == nil {
			continue
		}
		if n, ok := wr.PutRequest.Item["sk"].(*ddb.AttributeValueMemberN); ok {
			id, _ := strconv.ParseInt(n.Value, 10, 64)
			if it := byID[id]; it != nil {
				left = append(left, it)
			}
		}
	}
	return left, nil
}

// ---- raw JSON 1.0 (auth none only) ----

type rawClient struct {
	hc       *http.Client
	endpoint string
	table    string
}

// apiError is an error answer of the raw client.
type apiError struct {
	Status int
	Type   string
	Msg    string
}

func (e *apiError) Error() string { return fmt.Sprintf("%d %s: %s", e.Status, e.Type, e.Msg) }

func (r *rawClient) call(ctx context.Context, op string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+op)
	resp, err := r.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Type string `json:"__type"`
			Msg  string `json:"message"`
			Msg2 string `json:"Message"`
		}
		_ = json.Unmarshal(b, &e)
		t := e.Type
		if i := strings.LastIndexByte(t, '#'); i >= 0 {
			t = t[i+1:]
		}
		if e.Msg == "" {
			e.Msg = e.Msg2
		}
		return &apiError{Status: resp.StatusCode, Type: t, Msg: e.Msg}
	}
	if out != nil {
		return json.Unmarshal(b, out)
	}
	return nil
}

// JSON fragments are appended by hand: keys and values are ASCII letters
// and digits only, so no escaping is needed.
func (r *rawClient) appendKey(b []byte, id int64) []byte {
	b = append(b, `{"pk":{"S":"`...)
	b = append(b, pkOf(id)...)
	b = append(b, `"},"sk":{"N":"`...)
	b = strconv.AppendInt(b, id, 10)
	return append(b, `"}}`...)
}

func (r *rawClient) appendItem(b []byte, it *Item) []byte {
	b = r.appendKey(b, it.ID)
	b = b[:len(b)-1]
	for i, f := range it.Fields {
		b = append(b, `,"`...)
		b = append(b, fieldName[i]...)
		b = append(b, `":{"S":"`...)
		b = append(b, f...)
		b = append(b, `"}`...)
	}
	for i, g := range it.G {
		b = append(b, `,"g`...)
		b = strconv.AppendInt(b, int64(i), 10)
		b = append(b, `":{"S":"`...)
		b = append(b, g...)
		b = append(b, `"}`...)
	}
	return append(b, '}')
}

func (r *rawClient) head(op string) []byte {
	b := make([]byte, 0, 1400)
	b = append(b, `{"TableName":"`...)
	b = append(b, r.table...)
	return append(b, `",`...)
}

func (r *rawClient) Get(ctx context.Context, id int64) (bool, error) {
	b := r.head("GetItem")
	b = append(b, `"Key":`...)
	b = append(r.appendKey(b, id), '}')
	var out struct {
		Item map[string]json.RawMessage
	}
	if err := r.call(ctx, "GetItem", b, &out); err != nil {
		return false, err
	}
	return out.Item != nil, nil
}

func (r *rawClient) Update(ctx context.Context, id int64, field int, val string) error {
	b := r.head("UpdateItem")
	b = append(b, `"Key":`...)
	b = r.appendKey(b, id)
	b = append(b, `,"UpdateExpression":"SET #f = :v","ExpressionAttributeNames":{"#f":"`...)
	b = append(b, fieldName[field]...)
	b = append(b, `"},"ExpressionAttributeValues":{":v":{"S":"`...)
	b = append(b, val...)
	b = append(b, `"}}}`...)
	return r.call(ctx, "UpdateItem", b, nil)
}

func (r *rawClient) Put(ctx context.Context, it *Item) error {
	b := r.head("PutItem")
	b = append(b, `"Item":`...)
	b = append(r.appendItem(b, it), '}')
	return r.call(ctx, "PutItem", b, nil)
}

func (r *rawClient) Query(ctx context.Context, id int64, limit int) (int, error) {
	b := r.head("Query")
	b = append(b, `"KeyConditionExpression":"pk = :p AND sk >= :s","ExpressionAttributeValues":{":p":{"S":"`...)
	b = append(b, pkOf(id)...)
	b = append(b, `"},":s":{"N":"`...)
	b = strconv.AppendInt(b, id, 10)
	b = append(b, `"}},"Limit":`...)
	b = strconv.AppendInt(b, int64(limit), 10)
	b = append(b, '}')
	var out struct{ Count int }
	if err := r.call(ctx, "Query", b, &out); err != nil {
		return 0, err
	}
	return out.Count, nil
}

func (r *rawClient) Add(ctx context.Context, pk string, sk int64) error {
	b := r.head("UpdateItem")
	b = append(b, `"Key":{"pk":{"S":"`...)
	b = append(b, pk...)
	b = append(b, `"},"sk":{"N":"`...)
	b = strconv.AppendInt(b, sk, 10)
	b = append(b, `"}},"UpdateExpression":"ADD c :one","ExpressionAttributeValues":{":one":{"N":"1"}}}`...)
	return r.call(ctx, "UpdateItem", b, nil)
}

func (r *rawClient) BatchPut(ctx context.Context, items []*Item) ([]*Item, error) {
	b := make([]byte, 0, 1100*len(items)+64)
	b = append(b, `{"RequestItems":{"`...)
	b = append(b, r.table...)
	b = append(b, `":[`...)
	byID := make(map[int64]*Item, len(items))
	for i, it := range items {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, `{"PutRequest":{"Item":`...)
		b = r.appendItem(b, it)
		b = append(b, `}}`...)
		byID[it.ID] = it
	}
	b = append(b, `]}}`...)
	var out struct {
		UnprocessedItems map[string][]struct {
			PutRequest *struct {
				Item struct {
					SK struct{ N string } `json:"sk"`
				}
			}
		}
	}
	if err := r.call(ctx, "BatchWriteItem", b, &out); err != nil {
		return items, err
	}
	var left []*Item
	for _, wr := range out.UnprocessedItems[r.table] {
		if wr.PutRequest == nil {
			continue
		}
		id, _ := strconv.ParseInt(wr.PutRequest.Item.SK.N, 10, 64)
		if it := byID[id]; it != nil {
			left = append(left, it)
		}
	}
	return left, nil
}

// errKind names an error for the error table: the DynamoDB error name and
// HTTP status when the server answered, else the transport failure.
func errKind(err error) string {
	var ae *apiError
	if errors.As(err, &ae) {
		return fmt.Sprintf("%s (%d)", ae.Type, ae.Status)
	}
	status := 0
	var re *awshttp.ResponseError
	if errors.As(err, &re) {
		status = re.HTTPStatusCode()
	}
	var se smithy.APIError
	if errors.As(err, &se) {
		if status != 0 {
			return fmt.Sprintf("%s (%d)", se.ErrorCode(), status)
		}
		return se.ErrorCode()
	}
	if status != 0 {
		return fmt.Sprintf("HTTP %d", status)
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return "client timeout"
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return "canceled"
	}
	var oe *net.OpError
	if errors.As(err, &oe) {
		return "network: " + oe.Op
	}
	return "other: " + err.Error()
}
