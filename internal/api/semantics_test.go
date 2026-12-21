// Tests of the presence rules, Timestamp and the registry, checked against
// what DynamoDB Local sends (see testdata/oracle).

package api

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/types"
)

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestPresenceEncoding(t *testing.T) {
	cases := []struct {
		name string
		v    any
		want string
	}{
		// DynamoDB Local: GetItem on a missing key answers {}.
		{"GetItem no item", &GetItemOutput{}, `{}`},
		// DynamoDB Local: an empty Query answers {"Items":[],"Count":0,"ScannedCount":0}.
		{"Query empty", &QueryOutput{Items: []types.Item{}}, `{"Count":0,"Items":[],"ScannedCount":0}`},
		{"Scan empty", &ScanOutput{Items: []types.Item{}}, `{"Count":0,"Items":[],"ScannedCount":0}`},
		// Zero values behind pointers are sent: ReadCapacityUnits 0, DeletionProtectionEnabled false.
		{"zero pointers", &ProvisionedThroughputDescription{
			NumberOfDecreasesToday: Ptr(int64(0)), ReadCapacityUnits: Ptr(int64(0)),
		}, `{"NumberOfDecreasesToday":0,"ReadCapacityUnits":0}`},
		{"false bool", &TableDescription{DeletionProtectionEnabled: Ptr(false)}, `{"DeletionProtectionEnabled":false}`},
		{"empty string kept", &DescribeTableInput{TableName: Ptr("")}, `{"TableName":""}`},
		{"enum", &DescribeTimeToLiveOutput{TimeToLiveDescription: &TimeToLiveDescription{
			TimeToLiveStatus: Ptr(TimeToLiveStatusDisabled),
		}}, `{"TimeToLiveDescription":{"TimeToLiveStatus":"DISABLED"}}`},
		{"empty map kept", &ScanInput{TableName: Ptr("t"), ExpressionAttributeNames: map[string]string{}},
			`{"ExpressionAttributeNames":{},"TableName":"t"}`},
		{"timestamps", &BillingModeSummary{
			BillingMode:                       Ptr(BillingModePayPerRequest),
			LastUpdateToPayPerRequestDateTime: NewTimestamp(time.UnixMilli(1797849348257)),
		}, `{"BillingMode":"PAY_PER_REQUEST","LastUpdateToPayPerRequestDateTime":1797849348.257}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			// Compare as decoded JSON so member order does not matter.
			var got, want any
			if err := json.Unmarshal([]byte(mustJSON(t, c.v)), &got); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(c.want), &want); err != nil {
				t.Fatal(err)
			}
			if d := jsonDiff("$", want, got); d != "" {
				t.Errorf("%s: %s (got %s)", c.name, d, mustJSON(t, c.v))
			}
		})
	}
}

func TestPresenceDecoding(t *testing.T) {
	var absent, empty, null ScanInput
	if err := json.Unmarshal([]byte(`{"TableName":"t"}`), &absent); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"TableName":"","ExpressionAttributeNames":{},"AttributesToGet":[],"Limit":0,"ConsistentRead":false,"Select":""}`), &empty); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"TableName":null,"ExpressionAttributeNames":null,"Limit":null}`), &null); err != nil {
		t.Fatal(err)
	}
	if absent.ExpressionAttributeNames != nil || absent.AttributesToGet != nil || absent.Limit != nil ||
		absent.ConsistentRead != nil || absent.Select != nil || absent.ExclusiveStartKey != nil {
		t.Errorf("absent members decoded as present: %+v", absent)
	}
	if empty.TableName == nil || *empty.TableName != "" ||
		empty.ExpressionAttributeNames == nil || len(empty.ExpressionAttributeNames) != 0 ||
		empty.AttributesToGet == nil || empty.Limit == nil || *empty.Limit != 0 ||
		empty.ConsistentRead == nil || *empty.ConsistentRead || empty.Select == nil || *empty.Select != "" {
		t.Errorf("empty members decoded as absent: %+v", empty)
	}
	if null.TableName != nil || null.ExpressionAttributeNames != nil || null.Limit != nil {
		t.Errorf("null members decoded as present: %+v", null)
	}
}

func TestStreamRecordNames(t *testing.T) {
	// Member names as sent by DynamoDB Local in GetRecords (testdata/oracle/*-GetRecords.json).
	in := `{"eventID":"8fea6e22","eventName":"INSERT","eventVersion":"1.1","eventSource":"aws:dynamodb",` +
		`"awsRegion":"ddblocal","dynamodb":{"ApproximateCreationDateTime":1797849300.000,"SequenceNumber":"000000000000000000129",` +
		`"SizeBytes":9,"StreamViewType":"NEW_AND_OLD_IMAGES"},"userIdentity":{"PrincipalId":"dynamodb.amazonaws.com","Type":"Service"}}`
	var r Record
	if err := json.Unmarshal([]byte(in), &r); err != nil {
		t.Fatal(err)
	}
	if r.EventID == nil || *r.EventName != OperationTypeInsert || r.Dynamodb == nil || *r.Dynamodb.SizeBytes != 9 ||
		!r.Dynamodb.ApproximateCreationDateTime.Equal(time.Unix(1797849300, 0)) || *r.UserIdentity.Type != "Service" {
		t.Fatalf("decoded %+v", r)
	}
	roundTrip(t, []byte(in), new(Record))
}

func TestTimestamp(t *testing.T) {
	enc := []struct {
		ms   int64
		want string
	}{
		{1797849348257, "1797849348.257"},
		{0, "0.000"},
		{1797849300000, "1797849300.000"},
		{5, "0.005"},
		{-1500, "-1.500"},
	}
	for _, c := range enc {
		got := mustJSON(t, Timestamp{time.UnixMilli(c.ms)})
		if got != c.want {
			t.Errorf("marshal %d ms = %s, want %s", c.ms, got, c.want)
		}
	}
	// Sub-millisecond precision is rounded.
	if got := mustJSON(t, Timestamp{time.Unix(10, 999_600_000)}); got != "11.000" {
		t.Errorf("rounding: %s", got)
	}

	dec := []struct {
		in   string
		ms   int64
		fail bool
	}{
		{"1797849348.257", 1797849348257, false},
		{"1797849348", 1797849348000, false},
		{"1.797849348257E9", 1797849348257, false},
		{"0.000", 0, false},
		{"1797849348.2574", 1797849348257, false},
		{`"1797849348"`, 0, true},
		{`"2026-12-21T10:35:48Z"`, 0, true},
		{`true`, 0, true},
	}
	for _, c := range dec {
		var ts Timestamp
		err := json.Unmarshal([]byte(c.in), &ts)
		if c.fail {
			if err == nil {
				t.Errorf("unmarshal %s: no error", c.in)
			}
			continue
		}
		if err != nil {
			t.Errorf("unmarshal %s: %v", c.in, err)
			continue
		}
		if ts.UnixMilli() != c.ms || ts.Location() != time.UTC {
			t.Errorf("unmarshal %s = %v (%d ms), want %d ms UTC", c.in, ts.Time, ts.UnixMilli(), c.ms)
		}
	}
	var p *Timestamp
	if err := json.Unmarshal([]byte(`null`), &p); err != nil || p != nil {
		t.Errorf("null: %v %v", p, err)
	}
	if got := (Timestamp{time.UnixMilli(1500)}).EpochSeconds(); got != 1.5 {
		t.Errorf("EpochSeconds = %v", got)
	}
}

func TestRegistry(t *testing.T) {
	ops := Operations()
	if len(ops) != 61 {
		t.Fatalf("%d operations, want 57 DynamoDB + 4 Streams", len(ops))
	}
	seen := map[string]bool{}
	for _, o := range ops {
		if seen[o.Target()] {
			t.Errorf("duplicate %s", o.Target())
		}
		seen[o.Target()] = true
		got, ok := LookupOperation(o.Target())
		if !ok || got.Name != o.Name || got.Service != o.Service {
			t.Errorf("LookupOperation(%s) = %+v, %v", o.Target(), got, ok)
		}
	}
	for _, target := range []string{"DynamoDB_20120810.GetItem", "DynamoDBStreams_20120810.GetRecords"} {
		if _, ok := LookupOperation(target); !ok {
			t.Errorf("%s not found", target)
		}
	}
	for _, target := range []string{"", "GetItem", "DynamoDB_20120810.getitem", "DynamoDB_20120810.SearchVectors",
		"DynamoDBStreams_20120810.GetItem", "DynamoDB_20120810.GetRecords"} {
		if _, ok := LookupOperation(target); ok {
			t.Errorf("%q found", target)
		}
	}
	if _, ok := LookupOperation("DynamoDB_20120810.Query"); !ok {
		t.Error("Query")
	}
	if o, _ := LookupOperation("DynamoDB_20120810.Query"); !strings.HasSuffix(o.Target(), ".Query") {
		t.Error(o.Target())
	}
	// The returned slice is a copy.
	ops[0].Name = "changed"
	if Operations()[0].Name == "changed" {
		t.Error("Operations returns the internal slice")
	}
}

// TestLookupMatchesOracle checks LookupOperation against the X-Amz-Target
// values DynamoDB Local accepts or rejects (testdata/oracle_targets.json).
func TestLookupMatchesOracle(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("testdata", "oracle_targets.json"))
	if err != nil {
		t.Fatal(err)
	}
	var probes []struct {
		Target string `json:"target"`
		Status int    `json:"status"`
	}
	if err := json.Unmarshal(b, &probes); err != nil {
		t.Fatal(err)
	}
	for _, p := range probes {
		if _, ok := LookupOperation(p.Target); ok != (p.Status == 200) {
			t.Errorf("LookupOperation(%q) found=%v, DynamoDB Local answered %d", p.Target, ok, p.Status)
		}
	}
}

// TestUnmarshalCaseSensitive replays the decoding probes of
// testdata/oracle_decode.json.
func TestUnmarshalCaseSensitive(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("testdata", "oracle_decode.json"))
	if err != nil {
		t.Fatal(err)
	}
	var probes []struct {
		Target  string `json:"target"`
		Request string `json:"request"`
		Status  int    `json:"status"`
	}
	if err := json.Unmarshal(b, &probes); err != nil {
		t.Fatal(err)
	}
	if len(probes) != 6 {
		t.Fatalf("%d probes", len(probes))
	}
	var dt DescribeTableInput
	// 0: {"tablename":...} -> DynamoDB Local: TableName is null.
	if err := Unmarshal([]byte(probes[0].Request), &dt); err != nil || dt.TableName != nil {
		t.Errorf("probe 0: TableName %v, err %v (DynamoDB Local answered %d)", dt.TableName, err, probes[0].Status)
	}
	// encoding/json alone would have filled it.
	var lax DescribeTableInput
	if json.Unmarshal([]byte(probes[0].Request), &lax); lax.TableName == nil {
		t.Error("encoding/json is expected to match names case-insensitively")
	}
	// 1: unknown member ignored.
	dt = DescribeTableInput{}
	if err := Unmarshal([]byte(probes[1].Request), &dt); err != nil || dt.TableName == nil || *dt.TableName != "apidecode" {
		t.Errorf("probe 1: %+v, %v", dt, err)
	}
	// 2: "limit" is not Limit.
	var sc ScanInput
	if err := Unmarshal([]byte(probes[2].Request), &sc); err != nil || sc.Limit != nil || sc.TableName == nil {
		t.Errorf("probe 2: %+v, %v", sc, err)
	}
	// 3-5: DynamoDB Local is lenient with "5" and 1.5, and fails on "x"; the
	// structs reject all three (the HTTP layer decides what to answer).
	for _, i := range []int{3, 4, 5} {
		sc = ScanInput{}
		if err := Unmarshal([]byte(probes[i].Request), &sc); err == nil {
			t.Errorf("probe %d: %s decoded without error", i, probes[i].Request)
		}
	}

	// Nested members, maps of structs and slices of structs are matched exactly too.
	var ct CreateTableInput
	err = Unmarshal([]byte(`{"TableName":"t","KeySchema":[{"attributename":"a","KeyType":"HASH"}],`+
		`"GlobalSecondaryIndexes":[{"IndexName":"g","projection":{"ProjectionType":"ALL"}}]}`), &ct)
	if err != nil || ct.KeySchema[0].AttributeName != nil || *ct.KeySchema[0].KeyType != KeyTypeHash ||
		ct.GlobalSecondaryIndexes[0].Projection != nil {
		t.Errorf("nested: %+v, %v", ct, err)
	}
	var bg BatchGetItemInput
	err = Unmarshal([]byte(`{"RequestItems":{"t":{"projectionexpression":"a","ConsistentRead":true}}}`), &bg)
	if err != nil || bg.RequestItems["t"].ProjectionExpression != nil || !*bg.RequestItems["t"].ConsistentRead {
		t.Errorf("map of structs: %+v, %v", bg, err)
	}
	// Timestamps are left to Timestamp.UnmarshalJSON.
	var gi GetShardIteratorInput
	if err := Unmarshal([]byte(`{"Timestamp":1797849348.257,"shardid":"x"}`), &gi); err != nil ||
		gi.ShardId != nil || gi.Timestamp.UnixMilli() != 1797849348257 {
		t.Errorf("timestamp: %+v, %v", gi, err)
	}
	// Errors.
	for _, bad := range []string{``, `{`, `{"TableName":"t"} x`, `[]`} {
		if err := Unmarshal([]byte(bad), new(DescribeTableInput)); err == nil {
			t.Errorf("Unmarshal(%q): no error", bad)
		}
	}
	if err := Unmarshal([]byte(`{}`), DescribeTableInput{}); err == nil {
		t.Error("non-pointer accepted")
	}
}

func TestZeroTimestampOmitted(t *testing.T) {
	got := mustJSON(t, &ProvisionedThroughputDescription{
		LastDecreaseDateTime: NewTimestamp(time.Time{}),
		LastIncreaseDateTime: NewTimestamp(time.Unix(0, 0)),
	})
	if got != `{"LastIncreaseDateTime":0.000}` {
		t.Errorf("got %s", got)
	}
}
