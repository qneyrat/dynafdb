package globaltables_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/server"
)

const (
	east = "us-east-1"
	west = "us-west-2"
	eu   = "eu-west-1"
)

// TestDefaultMode (R2, R4, R5): without a region group the global tables
// surface answers as DynamoDB Local: the eight operations are
// UnknownOperationException whatever the body, UpdateTable ignores the
// global members, DescribeTable has none.
func TestDefaultMode(t *testing.T) {
	ctx := context.Background()
	cat, err := catalog.New(ctx, fdbtest.Open(t), catalog.Config{Region: east, Account: account})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.New(server.Config{Logger: quiet()}, cat, engine.New(cat))
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(srv)
	defer hs.Close()
	for _, op := range globaltables.OperationNames() {
		if !srv.Implemented("DynamoDB_20120810." + op) {
			t.Errorf("%s: no handler", op)
		}
		for _, body := range []string{`{}`, `{"GlobalTableName":5,"TableName":[1],"ReplicaUpdates":"x"}`} {
			wantErr(t, call(t, hs.URL, op, body), "UnknownOperationException", "An unknown operation was requested.")
		}
	}
	createTable(t, hs.URL, "dflt", nil)
	for _, body := range []string{
		`{"TableName":"dflt","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}]}`,
		`{"TableName":"dflt","MultiRegionConsistency":"BOGUS"}`,
		`{"TableName":"dflt","GlobalTableWitnessUpdates":[{"Create":{"RegionName":"us-east-2"}}]}`,
		`{"TableName":"dflt","DisassociationProtectionEnabled":false}`,
		`{"TableName":"dflt","GlobalTableSettingsReplicationMode":"BOGUS"}`,
	} {
		wantErr(t, call(t, hs.URL, "UpdateTable", body), "ValidationException", "Nothing to update")
	}
	r := ok(t, call(t, hs.URL, "UpdateTable", `{"TableName":"dflt","DeletionProtectionEnabled":true,"ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}]}`))
	d := describe(t, hs.URL, "dflt")
	for _, m := range []string{"Replicas", "GlobalTableVersion", "MultiRegionConsistency", "GlobalTableWitnesses", "DisassociationProtectionEnabled", "GlobalTableSettingsReplicationMode"} {
		if d[m] != nil || path(r.Body, "TableDescription", m) != nil {
			t.Errorf("%s present in the default mode", m)
		}
	}
	if d["DeletionProtectionEnabled"] != true {
		t.Errorf("real change not applied: %v", d["DeletionProtectionEnabled"])
	}
}

// TestConstraints (CP5): the model constraints, together in one message.
func TestConstraints(t *testing.T) {
	g := newGroup(t, false, east, west)
	createTable(t, g.regions[east].url, "cons", nil)
	for _, c := range []struct{ body, msg string }{
		{`{"TableName":"cons","ReplicaUpdates":[]}`,
			"1 validation error detected: Value '[]' at 'replicaUpdates' failed to satisfy constraint: Member must have length greater than or equal to 1"},
		{`{"TableName":"cons","ReplicaUpdates":[{"Create":{}}],"MultiRegionConsistency":"BOGUS"}`,
			"2 validation errors detected: Value null at 'replicaUpdates.1.member.create.regionName' failed to satisfy constraint: Member must not be null; " +
				"Value 'BOGUS' at 'multiRegionConsistency' failed to satisfy constraint: Member must satisfy enum value set: [EVENTUAL, STRONG]"},
		{`{"TableName":"cons","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2","ProvisionedThroughputOverride":{"ReadCapacityUnits":0}}}]}`,
			"1 validation error detected: Value '0' at 'replicaUpdates.1.member.create.provisionedThroughputOverride.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"},
		{`{"TableName":"cons","ReplicaUpdates":[{"Disassociate":{"RegionName":"us-east-1","DisassociationMode":"NOW"}}]}`,
			"1 validation error detected: Value 'NOW' at 'replicaUpdates.1.member.disassociate.disassociationMode' failed to satisfy constraint: Member must satisfy enum value set: [WAIT_FOR_REPLICATION]"},
		{`{"TableName":"cons","GlobalTableWitnessUpdates":[]}`,
			"1 validation error detected: Value '[]' at 'globalTableWitnessUpdates' failed to satisfy constraint: Member must have length greater than or equal to 1"},
	} {
		wantErr(t, g.call(east, "UpdateTable", c.body), "ValidationException", c.msg)
	}
}

// TestValidationOrder (CP4): one request per rule, in order.
func TestValidationOrder(t *testing.T) {
	g := newGroup(t, false, east, west)
	createTable(t, g.regions[east].url, "ord", nil)
	createTable(t, g.regions[west].url, "taken", nil)
	createTable(t, g.regions[east].url, "taken", nil)
	createTable(t, g.regions[east].url, "konly", map[string]any{"StreamSpecification": map[string]any{"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}})
	for _, c := range []struct{ body, typ, msg string }{
		{`{"TableName":"nope","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}]}`, "ResourceNotFoundException", catalog.MsgTableNotFound + ": Table: nope not found"},
		{`{"TableName":"ord","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"},"Delete":{"RegionName":"us-west-2"}}]}`, "ValidationException", globaltables.MsgOneAction},
		{`{"TableName":"ord","ReplicaUpdates":[{"Disassociate":{"RegionName":"us-east-1","DisassociationMode":"WAIT_FOR_REPLICATION"}}],"DeletionProtectionEnabled":true}`, "ValidationException", globaltables.MsgDisassociateAlone},
		{`{"TableName":"ord","DisassociationProtectionEnabled":false,"DeletionProtectionEnabled":true}`, "ValidationException", globaltables.MsgProtectionAlone},
		{`{"TableName":"ord","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}},{"Create":{"RegionName":"us-west-2"}}]}`, "ValidationException", globaltables.MsgOnePerRegion},
		{`{"TableName":"ord","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}],"DeletionProtectionEnabled":true}`, "ValidationException", globaltables.MsgCombined},
		{`{"TableName":"ord","ReplicaUpdates":[{"Create":{"RegionName":"ap-south-1"}}]}`, "ValidationException", "One or more parameter values were invalid: Region ap-south-1 is not a known region"},
		{`{"TableName":"ord","ReplicaUpdates":[{"Create":{"RegionName":"us-east-1"}}]}`, "ValidationException", "One or more parameter values were invalid: A replica already exists in Region us-east-1"},
		{`{"TableName":"ord","ReplicaUpdates":[{"Delete":{"RegionName":"us-west-2"}}]}`, "ValidationException", "One or more parameter values were invalid: No replica exists in Region us-west-2"},
		{`{"TableName":"ord","ReplicaUpdates":[{"Disassociate":{"RegionName":"us-west-2","DisassociationMode":"WAIT_FOR_REPLICATION"}}]}`, "ValidationException", "One or more parameter values were invalid: Disassociate must name the Region of the request (us-east-1)"},
		{`{"TableName":"ord","MultiRegionConsistency":"EVENTUAL"}`, "ValidationException", globaltables.MsgConsistencyNoCreate},
		{`{"TableName":"ord","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}],"GlobalTableWitnessUpdates":[{"Create":{"RegionName":"eu-west-1"}}]}`, "ValidationException", "One or more parameter values were invalid: Region eu-west-1 is not a known region"},
		{`{"TableName":"ord","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}],"MultiRegionConsistency":"STRONG"}`, "ValidationException", globaltables.MsgStrongParticipants},
		{`{"TableName":"ord","ReplicaUpdates":[{"Disassociate":{"RegionName":"us-east-1","DisassociationMode":"WAIT_FOR_REPLICATION"}}]}`, "ValidationException", globaltables.MsgNotGlobal},
		{`{"TableName":"konly","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}]}`, "ValidationException", globaltables.MsgStreamView},
		{`{"TableName":"taken","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}]}`, "ValidationException", "One or more parameter values were invalid: Table taken already exists in Region us-west-2"},
	} {
		r := g.call(east, "UpdateTable", c.body)
		if r.Status != http.StatusBadRequest || r.errType() != c.typ || r.msg() != c.msg {
			t.Errorf("%s:\n got %s %q\nwant %s %q", c.body, r.errType(), r.msg(), c.typ, c.msg)
		}
	}
	// Without a multi-region cell, STRONG is refused once the request is
	// otherwise valid (the witness region is unknown here: no cell).
	wantErr(t, g.call(east, "UpdateTable", `{"TableName":"ord","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}},{"Create":{"RegionName":"us-west-2"}}],"MultiRegionConsistency":"STRONG"}`), "ValidationException", globaltables.MsgOnePerRegion)
}

// TestMRECLifecycle (CP1, CP3, CP6, CP12, CP14): replica created in its
// region with the same schema and a NEW_AND_OLD_IMAGES stream, ACTIVE,
// described from both regions, the empty backend marked; then deleted.
func TestMRECLifecycle(t *testing.T) {
	g := newGroup(t, false, east, west, eu)
	ue := g.regions[east].url
	createTable(t, ue, "mrec", map[string]any{
		"AttributeDefinitions": []any{map[string]any{"AttributeName": "pk", "AttributeType": "S"}, map[string]any{"AttributeName": "g", "AttributeType": "N"}},
		"GlobalSecondaryIndexes": []any{map[string]any{"IndexName": "byg", "KeySchema": []any{map[string]any{"AttributeName": "g", "KeyType": "HASH"}},
			"Projection": map[string]any{"ProjectionType": "ALL"}}},
	})
	r := ok(t, g.call(east, "UpdateTable", `{"TableName":"mrec","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2","ProvisionedThroughputOverride":{"ReadCapacityUnits":7},"TableClassOverride":"STANDARD_INFREQUENT_ACCESS"}}]}`))
	td := r.Body["TableDescription"].(map[string]any)
	if td["TableStatus"] != "UPDATING" || td["GlobalTableVersion"] != "2019.11.21" || td["MultiRegionConsistency"] != "EVENTUAL" {
		t.Fatalf("response: %s", r.Raw)
	}
	if st := replicaStatuses(td); st[east] != "ACTIVE" || st[west] != "CREATING" {
		t.Fatalf("replicas in the response: %v", st)
	}
	if path(td, "StreamSpecification", "StreamViewType") != "NEW_AND_OLD_IMAGES" {
		t.Fatalf("stream not enabled: %v", td["StreamSpecification"])
	}
	wantErr(t, g.call(east, "UpdateTable", `{"TableName":"mrec","ReplicaUpdates":[{"Create":{"RegionName":"eu-west-1"}}]}`), "ResourceInUseException", globaltables.MsgBusy+"mrec")
	eventually(t, "replica ACTIVE", func() bool {
		d := describe(t, ue, "mrec")
		return d["TableStatus"] == "ACTIVE" && replicaStatuses(d)[west] == "ACTIVE"
	})
	dw := describe(t, g.regions[west].url, "mrec")
	if dw["TableStatus"] != "ACTIVE" || dw["GlobalTableVersion"] != "2019.11.21" || len(replicaStatuses(dw)) != 2 {
		t.Fatalf("replica table in us-west-2: %v", dw)
	}
	if path(dw, "StreamSpecification", "StreamViewType") != "NEW_AND_OLD_IMAGES" || len(dw["GlobalSecondaryIndexes"].([]any)) != 1 {
		t.Fatalf("replica schema: %v", dw)
	}
	if !strings.HasSuffix(path(dw, "TableArn").(string), ":us-west-2:"+account+":table/mrec") {
		t.Fatalf("ARN %v", dw["TableArn"])
	}
	for _, x := range describe(t, ue, "mrec")["Replicas"].([]any) {
		m := x.(map[string]any)
		if m["RegionName"] == west {
			if m["ReplicaStatusDescription"] != globaltables.MsgNotReplicating || path(m, "ProvisionedThroughputOverride", "ReadCapacityUnits") != 7.0 ||
				path(m, "ReplicaTableClassSummary", "TableClass") != "STANDARD_INFREQUENT_ACCESS" || m["ReplicaArn"] != "arn:aws:dynamodb:us-west-2:"+account+":table/mrec" {
				t.Fatalf("replica description: %v", m)
			}
		}
	}
	// Streams stay enabled on a replica (CP14).
	wantErr(t, g.call(west, "UpdateTable", `{"TableName":"mrec","StreamSpecification":{"StreamEnabled":false}}`), "ValidationException", globaltables.MsgStreamDisable)
	// A third region, then removal of the second.
	ok(t, g.call(east, "UpdateTable", `{"TableName":"mrec","ReplicaUpdates":[{"Create":{"RegionName":"eu-west-1"}}]}`))
	eventually(t, "third replica", func() bool {
		return replicaStatuses(describe(t, g.regions[west].url, "mrec"))[eu] == "ACTIVE"
	})
	ok(t, g.call(east, "UpdateTable", `{"TableName":"mrec","ReplicaUpdates":[{"Delete":{"RegionName":"us-west-2"}}]}`))
	eventually(t, "replica deleted", func() bool {
		r := g.call(west, "DescribeTable", `{"TableName":"mrec"}`)
		return r.Status == http.StatusBadRequest && r.errType() == "ResourceNotFoundException" && len(replicaStatuses(describe(t, ue, "mrec"))) == 2
	})
	if st := replicaStatuses(describe(t, g.regions[eu].url, "mrec")); len(st) != 2 || st[west] != "" {
		t.Fatalf("eu-west-1 view after the deletion: %v", st)
	}
	// DeleteTable of a replica: it leaves the group (CP12).
	ok(t, g.call(eu, "DeleteTable", `{"TableName":"mrec"}`))
	eventually(t, "regional again", func() bool { return describe(t, ue, "mrec")["Replicas"] == nil })
}

// TestDisassociate (CP8): protection, then the local replica leaves; with
// two replicas both become regional.
func TestDisassociate(t *testing.T) {
	g := newGroup(t, false, east, west)
	createTable(t, g.regions[east].url, "dis", nil)
	ok(t, g.call(east, "UpdateTable", `{"TableName":"dis","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}]}`))
	eventually(t, "replica", func() bool { return describe(t, g.regions[east].url, "dis")["TableStatus"] == "ACTIVE" })
	if d := describe(t, g.regions[west].url, "dis"); d["DisassociationProtectionEnabled"] != true {
		t.Fatalf("protection: %v", d["DisassociationProtectionEnabled"])
	}
	dis := `{"TableName":"dis","ReplicaUpdates":[{"Disassociate":{"RegionName":"us-west-2","DisassociationMode":"WAIT_FOR_REPLICATION"}}]}`
	wantErr(t, g.call(west, "UpdateTable", dis), "ValidationException", globaltables.MsgProtected)
	ok(t, g.call(west, "UpdateTable", `{"TableName":"dis","DisassociationProtectionEnabled":false}`))
	ok(t, g.call(west, "UpdateTable", dis))
	eventually(t, "both regional", func() bool {
		return describe(t, g.regions[west].url, "dis")["Replicas"] == nil && describe(t, g.regions[east].url, "dis")["Replicas"] == nil
	})
	ok(t, g.call(west, "PutItem", `{"TableName":"dis","Item":{"pk":{"S":"a"}}}`)) // the table and its data stay
}

// TestStrong (S1, S2, S3, S5, S8, and the region gate): an empty table of
// us-east-1 converted to STRONG with us-west-2 and the witness lives in
// the multi-region cell, read and written from both regions; a regional
// table of a region stays invisible to the other.
func TestStrong(t *testing.T) {
	g := newGroup(t, true, east, west)
	ue, uw := g.regions[east].url, g.regions[west].url
	createTable(t, ue, "gtab", nil)
	createTable(t, ue, "local", nil)
	ok(t, call(t, ue, "PutItem", `{"TableName":"local","Item":{"pk":{"S":"x"}}}`))
	wantErr(t, call(t, uw, "GetItem", `{"TableName":"local","Key":{"pk":{"S":"x"}}}`), "ResourceNotFoundException", "")
	// Refusals (S1).
	wantErr(t, call(t, ue, "UpdateTable", `{"TableName":"local","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}],"GlobalTableWitnessUpdates":[{"Create":{"RegionName":"us-east-2"}}],"MultiRegionConsistency":"STRONG"}`),
		"ValidationException", globaltables.MsgStrongNotEmpty)
	wantErr(t, call(t, ue, "UpdateTable", `{"TableName":"gtab","GlobalTableWitnessUpdates":[{"Create":{"RegionName":"us-east-2"}}],"MultiRegionConsistency":"STRONG"}`),
		"ValidationException", globaltables.MsgConsistencyNoCreate)
	r := ok(t, call(t, ue, "UpdateTable", `{"TableName":"gtab","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}],"GlobalTableWitnessUpdates":[{"Create":{"RegionName":"us-east-2"}}],"MultiRegionConsistency":"STRONG"}`))
	if path(r.Body, "TableDescription", "MultiRegionConsistency") != "STRONG" {
		t.Fatalf("response: %s", r.Raw)
	}
	eventually(t, "STRONG ACTIVE", func() bool {
		d := describe(t, uw, "gtab")
		w, _ := d["GlobalTableWitnesses"].([]any)
		return d["TableStatus"] == "ACTIVE" && replicaStatuses(d)[west] == "ACTIVE" && len(w) == 1 && w[0].(map[string]any)["WitnessStatus"] == "ACTIVE"
	})
	if g.regions[east].strong == nil || !g.regions[west].front.Strong("gtab") {
		t.Fatal("gt not routed to the multi-region cell")
	}
	if d := describe(t, uw, "gtab"); !strings.Contains(d["TableArn"].(string), ":us-west-2:") || d["DisassociationProtectionEnabled"] != nil {
		t.Fatalf("description from us-west-2: %v", d)
	}
	// S2: a strong read in one region sees the write of the other.
	for i := 0; i < 50; i++ {
		w, rd := ue, uw
		if i%2 == 1 {
			w, rd = uw, ue
		}
		v := strings.Repeat("v", i+1)
		ok(t, call(t, w, "PutItem", map[string]any{"TableName": "gtab", "Item": map[string]any{"pk": map[string]any{"S": "k"}, "v": map[string]any{"S": v}}}))
		got := ok(t, call(t, rd, "GetItem", `{"TableName":"gtab","Key":{"pk":{"S":"k"}},"ConsistentRead":true}`))
		if path(got.Body, "Item", "v", "S") != v {
			t.Fatalf("round %d: read %v, want %s", i, got.Body["Item"], v)
		}
	}
	// S3: concurrent conditional creations from both regions: exactly one wins.
	for i := 0; i < 10; i++ {
		var wg sync.WaitGroup
		res := make([]resp, 2)
		for j, u := range []string{ue, uw} {
			wg.Add(1)
			go func(j int, u string) {
				defer wg.Done()
				res[j] = call(t, u, "PutItem", map[string]any{"TableName": "gtab", "Item": map[string]any{"pk": map[string]any{"S": "c" + string(rune('a'+i))}},
					"ConditionExpression": "attribute_not_exists(pk)"})
			}(j, u)
		}
		wg.Wait()
		okN := 0
		for _, x := range res {
			switch {
			case x.Status == http.StatusOK:
				okN++
			case x.errType() != "ConditionalCheckFailedException":
				t.Fatalf("unexpected answer %s", x.Raw)
			}
		}
		if okN != 1 {
			t.Fatalf("round %d: %d conditional creations succeeded", i, okN)
		}
	}
	// S5: unsupported operations, refused before anything runs.
	wantErr(t, call(t, uw, "TransactWriteItems", `{"TransactItems":[{"Put":{"TableName":"gtab","Item":{"pk":{"S":"t"}}}}]}`), "ValidationException", globaltables.MsgStrongTransactions)
	wantErr(t, call(t, ue, "TransactGetItems", `{"TransactItems":[{"Get":{"TableName":"gtab","Key":{"pk":{"S":"t"}}}}]}`), "ValidationException", globaltables.MsgStrongTransactions)
	wantErr(t, call(t, ue, "ExecuteTransaction", `{"TransactStatements":[{"Statement":"INSERT INTO \"gtab\" VALUE {'pk':'t'}"}]}`), "ValidationException", globaltables.MsgStrongTransactions)
	wantErr(t, call(t, ue, "UpdateTimeToLive", `{"TableName":"gtab","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}}`), "ValidationException", globaltables.MsgStrongTTLUpdate)
	wantErr(t, call(t, uw, "DeleteTable", `{"TableName":"gtab"}`), "ValidationException", globaltables.MsgStrongDelete)
	wantErr(t, call(t, ue, "UpdateTable", `{"TableName":"gtab","ReplicaUpdates":[{"Delete":{"RegionName":"us-west-2"}}]}`), "ValidationException", globaltables.MsgStrongRemoveAll)
	wantErr(t, call(t, ue, "BatchWriteItem", `{"RequestItems":{"gtab":[{"PutRequest":{"Item":{"pk":{"S":"b"}}}}],"local":[{"PutRequest":{"Item":{"pk":{"S":"b"}}}}]}}`), "ValidationException", globaltables.MsgMixed)
	// ListTables merges both cells.
	if names := ok(t, call(t, ue, "ListTables", `{}`)).Body["TableNames"].([]any); len(names) != 2 {
		t.Fatalf("ListTables us-east-1: %v", names)
	}
	if names := ok(t, call(t, uw, "ListTables", `{}`)).Body["TableNames"].([]any); len(names) != 1 || names[0] != "gtab" {
		t.Fatalf("ListTables us-west-2: %v", names)
	}
	// S8: back to a regional table of us-west-2 (the region of the request).
	ok(t, call(t, uw, "UpdateTable", `{"TableName":"gtab","ReplicaUpdates":[{"Delete":{"RegionName":"us-east-1"}}],"GlobalTableWitnessUpdates":[{"Delete":{"RegionName":"us-east-2"}}]}`))
	eventually(t, "owned by us-west-2", func() bool {
		r := call(t, ue, "GetItem", `{"TableName":"gtab","Key":{"pk":{"S":"k"}}}`)
		return r.errType() == "ResourceNotFoundException" && describe(t, uw, "gtab")["Replicas"] == nil
	})
	ok(t, call(t, uw, "GetItem", `{"TableName":"gtab","Key":{"pk":{"S":"k"}},"ConsistentRead":true}`))
	wantErr(t, call(t, uw, "UpdateTable", `{"TableName":"gtab","ReplicaUpdates":[{"Create":{"RegionName":"us-east-1"}}]}`), "ValidationException", globaltables.MsgStrongCellOnly)
	// Its items are already in the multi-region cell: converting it again
	// needs no copy.
	ok(t, call(t, uw, "UpdateTable", `{"TableName":"gtab","ReplicaUpdates":[{"Create":{"RegionName":"us-east-1"}}],"GlobalTableWitnessUpdates":[{"Create":{"RegionName":"us-east-2"}}],"MultiRegionConsistency":"STRONG"}`))
	eventually(t, "STRONG again", func() bool { return replicaStatuses(describe(t, ue, "gtab"))[east] == "ACTIVE" })
}

// TestLegacy (CP16, CP17, CP19, CP20): version 2017.11.29.
func TestLegacy(t *testing.T) {
	g := newGroup(t, false, east, west)
	stream := map[string]any{"StreamSpecification": map[string]any{"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"}}
	createTable(t, g.regions[east].url, "leg", stream)
	cg := `{"GlobalTableName":"leg","ReplicationGroup":[{"RegionName":"us-east-1"},{"RegionName":"us-west-2"}]}`
	wantErr(t, g.call(east, "CreateGlobalTable", cg), "TableNotFoundException", "Table: leg not found in Region us-west-2")
	createTable(t, g.regions[west].url, "leg", nil)
	wantErr(t, g.call(east, "CreateGlobalTable", cg), "ValidationException", "One or more parameter values were invalid: Replica tables must have streams enabled with the stream view type NEW_AND_OLD_IMAGES")
	ok(t, g.call(west, "UpdateTable", `{"TableName":"leg","StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_AND_OLD_IMAGES"}}`))
	ok(t, g.call(west, "PutItem", `{"TableName":"leg","Item":{"pk":{"S":"a"}}}`))
	wantErr(t, g.call(east, "CreateGlobalTable", cg), "ValidationException", "One or more parameter values were invalid: Replica tables must be empty")
	ok(t, g.call(west, "DeleteItem", `{"TableName":"leg","Key":{"pk":{"S":"a"}}}`))
	r := ok(t, g.call(east, "CreateGlobalTable", cg))
	if path(r.Body, "GlobalTableDescription", "GlobalTableStatus") != "CREATING" || path(r.Body, "GlobalTableDescription", "GlobalTableArn") != "arn:aws:dynamodb::"+account+":global-table/leg" {
		t.Fatalf("CreateGlobalTable: %s", r.Raw)
	}
	wantErr(t, g.call(east, "CreateGlobalTable", cg), "GlobalTableAlreadyExistsException", "")
	eventually(t, "ACTIVE in both", func() bool {
		a := ok(t, g.call(east, "DescribeGlobalTable", `{"GlobalTableName":"leg"}`))
		b := g.call(west, "DescribeGlobalTable", `{"GlobalTableName":"leg"}`)
		return path(a.Body, "GlobalTableDescription", "GlobalTableStatus") == "ACTIVE" && b.Status == http.StatusOK
	})
	if d := describe(t, g.regions[east].url, "leg"); d["GlobalTableVersion"] != nil {
		t.Fatalf("a 2017 table has GlobalTableVersion: %v", d["GlobalTableVersion"])
	}
	wantErr(t, g.call(east, "DescribeGlobalTable", `{"GlobalTableName":"nope"}`), "GlobalTableNotFoundException", "Global table not found: Global table with name: nope does not exist.")
	l := ok(t, g.call(west, "ListGlobalTables", `{"Limit":1}`))
	if gt := l.Body["GlobalTables"].([]any); len(gt) != 1 || gt[0].(map[string]any)["GlobalTableName"] != "leg" {
		t.Fatalf("ListGlobalTables: %s", l.Raw)
	}
	wantErr(t, g.call(west, "ListGlobalTables", `{"Limit":0}`), "ValidationException",
		"1 validation error detected: Value '0' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1")
	if gt := ok(t, g.call(west, "ListGlobalTables", `{"RegionName":"eu-west-1"}`)).Body["GlobalTables"].([]any); len(gt) != 0 {
		t.Fatalf("filtered list: %v", gt)
	}
	s := ok(t, g.call(east, "DescribeGlobalTableSettings", `{"GlobalTableName":"leg"}`))
	if rs := s.Body["ReplicaSettings"].([]any); len(rs) != 2 {
		t.Fatalf("settings: %s", s.Raw)
	}
	wantErr(t, g.call(east, "UpdateGlobalTable", `{"GlobalTableName":"leg","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}]}`), "ReplicaAlreadyExistsException", "")
	wantErr(t, g.call(east, "UpdateGlobalTable", `{"GlobalTableName":"leg","ReplicaUpdates":[{"Delete":{"RegionName":"eu-west-1"}}]}`), "ReplicaNotFoundException", "")
	// 2019 operations refuse a 2017 table, and the reverse.
	wantErr(t, g.call(east, "UpdateTable", `{"TableName":"leg","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}]}`), "ValidationException", "")
	ok(t, g.call(east, "UpdateGlobalTable", `{"GlobalTableName":"leg","ReplicaUpdates":[{"Delete":{"RegionName":"us-west-2"}}]}`))
	eventually(t, "us-west-2 out of the group", func() bool {
		return g.call(west, "DescribeGlobalTable", `{"GlobalTableName":"leg"}`).errType() == "GlobalTableNotFoundException"
	})
	ok(t, g.call(west, "GetItem", `{"TableName":"leg","Key":{"pk":{"S":"a"}}}`)) // the table stays
}

// TestAutoScaling (CP15): recorded and described, never applied.
func TestAutoScaling(t *testing.T) {
	g := newGroup(t, false, east, west)
	createTable(t, g.regions[east].url, "asc", map[string]any{"BillingMode": "PROVISIONED", "ProvisionedThroughput": map[string]any{"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}})
	wantErr(t, g.call(east, "DescribeTableReplicaAutoScaling", `{"TableName":"nope"}`), "ResourceNotFoundException", catalog.MsgTableNotFound+": Table: nope not found")
	wantErr(t, g.call(east, "UpdateTableReplicaAutoScaling", `{"TableName":"asc","ReplicaUpdates":[{"RegionName":"us-west-2"}]}`), "ValidationException", "One or more parameter values were invalid: No replica exists in Region us-west-2")
	wantErr(t, g.call(east, "UpdateTableReplicaAutoScaling", `{"TableName":"asc","ProvisionedWriteCapacityAutoScalingUpdate":{"MinimumUnits":10,"MaximumUnits":5}}`), "ValidationException", "")
	r := ok(t, g.call(east, "UpdateTableReplicaAutoScaling", `{"TableName":"asc","ProvisionedWriteCapacityAutoScalingUpdate":{"MinimumUnits":1,"MaximumUnits":50,"ScalingPolicyUpdate":{"TargetTrackingScalingPolicyConfiguration":{"TargetValue":70}}}}`))
	if path(r.Body, "TableAutoScalingDescription", "TableStatus") != "UPDATING" {
		t.Fatalf("update: %s", r.Raw)
	}
	d := ok(t, g.call(east, "DescribeTableReplicaAutoScaling", `{"TableName":"asc"}`))
	rs := path(d.Body, "TableAutoScalingDescription", "Replicas").([]any)
	if len(rs) != 1 || path(rs[0].(map[string]any), "ReplicaProvisionedWriteCapacityAutoScalingSettings", "MaximumUnits") != 50.0 {
		t.Fatalf("describe: %s", d.Raw)
	}
	if pt := describe(t, g.regions[east].url, "asc")["ProvisionedThroughput"].(map[string]any); pt["WriteCapacityUnits"] != 5.0 {
		t.Fatalf("capacity changed: %v", pt)
	}
}

// TestInterRegionAuth: the inter-region API refuses unsigned or badly
// signed requests.
func TestInterRegionAuth(t *testing.T) {
	g := newGroup(t, false, east, west)
	for _, h := range []map[string]string{{}, {"X-Dynafdb-Region": west, "X-Dynafdb-Date": "1", "X-Dynafdb-Signature": "00"}} {
		req, _ := http.NewRequest(http.MethodPost, g.regions[east].url+globaltables.PathPrefix+"describe", strings.NewReader(`{"table":"x"}`))
		for k, v := range h {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("status %d, want 403", resp.StatusCode)
		}
	}
}

// TestIdempotentReplicaCreate (CP10): commit_unknown_result on the
// UpdateTable that creates a replica: the replay answers the first
// response, and one creation job only.
func TestIdempotentReplicaCreate(t *testing.T) {
	g := newGroup(t, false, east, west)
	r := g.regions[east]
	createTable(t, r.url, "idem", nil)
	f := &fdbx.Faults{}
	r.cat.DB().SetFaults(f)
	f.UnknownNext(1)
	res := ok(t, g.call(east, "UpdateTable", `{"TableName":"idem","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}]}`))
	r.cat.DB().SetFaults(nil)
	if path(res.Body, "TableDescription", "TableStatus") != "UPDATING" {
		t.Fatalf("response: %s", res.Raw)
	}
	js, err := r.cat.Jobs.(*jobs.Queue).List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, j := range js {
		if j.Kind == globaltables.KindReplica {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%d replica jobs, want 1", n)
	}
	eventually(t, "replica ACTIVE", func() bool { return describe(t, r.url, "idem")["TableStatus"] == "ACTIVE" })
}

// TestStrongConversionUnderWrites: a writer runs while an empty table is
// converted to STRONG. Either the conversion is refused (the table is no
// longer empty) or it succeeds; in both cases every acknowledged write is
// readable afterwards, wherever the table now lives.
func TestStrongConversionUnderWrites(t *testing.T) {
	g := newGroup(t, true, east, west)
	ue := g.regions[east].url
	converted, refused, acked := 0, 0, 0
	for i := 0; i < 12; i++ {
		name := fmt.Sprintf("race%02d", i)
		createTable(t, ue, name, nil)
		var (
			mu   sync.Mutex
			keys []string
		)
		stop, done := make(chan struct{}), make(chan struct{})
		go func(delay time.Duration) {
			defer close(done)
			time.Sleep(delay)
			for j := 0; ; j++ {
				select {
				case <-stop:
					return
				default:
				}
				k := fmt.Sprintf("k%04d", j)
				r, err := try(ue, "PutItem", map[string]any{"TableName": name, "Item": map[string]any{"pk": map[string]any{"S": k}}})
				if err == nil && r.Status == http.StatusOK {
					mu.Lock()
					keys = append(keys, k)
					mu.Unlock()
				}
			}
		}(time.Duration(i%6) * time.Millisecond)
		r := call(t, ue, "UpdateTable", map[string]any{"TableName": name, "ReplicaUpdates": []any{map[string]any{"Create": map[string]any{"RegionName": west}}},
			"GlobalTableWitnessUpdates": []any{map[string]any{"Create": map[string]any{"RegionName": "us-east-2"}}}, "MultiRegionConsistency": "STRONG"})
		time.Sleep(100 * time.Millisecond)
		close(stop)
		<-done
		switch {
		case r.Status == http.StatusOK:
			converted++
		case r.errType() == "ValidationException" && r.msg() == globaltables.MsgStrongNotEmpty:
			refused++
		default:
			t.Fatalf("conversion %d: %s", i, r.Raw)
		}
		for _, k := range keys {
			got := call(t, ue, "GetItem", map[string]any{"TableName": name, "Key": map[string]any{"pk": map[string]any{"S": k}}, "ConsistentRead": true})
			if got.Status != http.StatusOK || got.Body["Item"] == nil {
				t.Fatalf("table %s: acknowledged write %s lost (conversion %d): %s", name, k, r.Status, got.Raw)
			}
		}
		acked += len(keys)
	}
	t.Logf("%d converted, %d refused, %d acknowledged writes read back", converted, refused, acked)
}
