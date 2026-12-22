// Decoding tests of the global tables surface: request bodies of the AWS
// developer guide tutorials (MREC replicas, MRSC with a witness, deletion,
// disassociation), the presence rules on the replica lists, a
// TableDescription of a replica, the helpers of globaltables.go, and the
// bodies recorded by test/globaltables/spec_probe.py.

package api

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
)

func decodeUpdateTable(t *testing.T, body string) *UpdateTableInput {
	t.Helper()
	var in UpdateTableInput
	if err := Unmarshal([]byte(body), &in); err != nil {
		t.Fatalf("Unmarshal(%s): %v", body, err)
	}
	return &in
}

func TestGlobalTablesUpdateTableBodies(t *testing.T) {
	cases := []struct {
		name, body string
		actions    [][]string // per ReplicaUpdates member
		regions    []string
		witness    [][]string
		mrc        MultiRegionConsistency
	}{
		// V2globaltables.tutorial: add a replica (MREC, the default mode).
		{name: "mrec-create", body: `{"TableName":"MusicTable","ReplicaUpdates":[{"Create":{"RegionName":"us-east-1"}}]}`,
			actions: [][]string{{"Create"}}, regions: []string{"us-east-1"}},
		// Same tutorial: remove a replica.
		{name: "mrec-delete", body: `{"TableName":"MusicTable","ReplicaUpdates":[{"Delete":{"RegionName":"eu-west-1"}}]}`,
			actions: [][]string{{"Delete"}}, regions: []string{"eu-west-1"}},
		// MRSC: one replica and a witness, STRONG.
		{name: "mrsc-witness", body: `{"TableName":"MusicTable","ReplicaUpdates":[{"Create":{"RegionName":"us-east-1"}}],` +
			`"GlobalTableWitnessUpdates":[{"Create":{"RegionName":"us-west-2"}}],"MultiRegionConsistency":"STRONG"}`,
			actions: [][]string{{"Create"}}, regions: []string{"us-east-1"}, witness: [][]string{{"Create"}},
			mrc: MultiRegionConsistencyStrong},
		// MRSC: back to a single-Region table (replica and witness together).
		{name: "mrsc-delete", body: `{"TableName":"MusicTable","ReplicaUpdates":[{"Delete":{"RegionName":"us-east-1"}}],` +
			`"GlobalTableWitnessUpdates":[{"Delete":{"RegionName":"us-west-2"}}]}`,
			actions: [][]string{{"Delete"}}, regions: []string{"us-east-1"}, witness: [][]string{{"Delete"}}},
		// globaltables-disassociate.
		{name: "disassociate", body: `{"TableName":"Music","ReplicaUpdates":[{"Disassociate":{"RegionName":"us-west-2","DisassociationMode":"WAIT_FOR_REPLICATION"}}]}`,
			actions: [][]string{{"Disassociate"}}, regions: []string{"us-west-2"}},
		// Replica-specific settings.
		{name: "update-overrides", body: `{"TableName":"t","ReplicaUpdates":[{"Update":{"RegionName":"eu-west-1",` +
			`"ProvisionedThroughputOverride":{"ReadCapacityUnits":7},"OnDemandThroughputOverride":{"MaxReadRequestUnits":9},` +
			`"TableClassOverride":"STANDARD_INFREQUENT_ACCESS","KMSMasterKeyId":"alias/k",` +
			`"GlobalSecondaryIndexes":[{"IndexName":"g1","ProvisionedThroughputOverride":{"ReadCapacityUnits":3}}]}}]}`,
			actions: [][]string{{"Update"}}, regions: []string{"eu-west-1"}},
		// Two actions in one member, and a member without any: the decoder
		// keeps both shapes; validation refuses them.
		{name: "two-actions", body: `{"TableName":"t","ReplicaUpdates":[{"Create":{"RegionName":"a"},"Delete":{"RegionName":"b"}},{}]}`,
			actions: [][]string{{"Create", "Delete"}, nil}, regions: []string{"a", ""}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			in := decodeUpdateTable(t, c.body)
			if len(in.ReplicaUpdates) != len(c.actions) {
				t.Fatalf("ReplicaUpdates: %d members, want %d", len(in.ReplicaUpdates), len(c.actions))
			}
			for i, u := range in.ReplicaUpdates {
				if got := u.Actions(); !slices.Equal(got, c.actions[i]) {
					t.Errorf("member %d: actions %v, want %v", i, got, c.actions[i])
				}
				r, ok := u.Region()
				if r != c.regions[i] || ok != (c.regions[i] != "") {
					t.Errorf("member %d: region %q %v, want %q", i, r, ok, c.regions[i])
				}
			}
			if len(in.GlobalTableWitnessUpdates) != len(c.witness) {
				t.Fatalf("GlobalTableWitnessUpdates: %d members, want %d", len(in.GlobalTableWitnessUpdates), len(c.witness))
			}
			for i, w := range in.GlobalTableWitnessUpdates {
				if got := w.Actions(); !slices.Equal(got, c.witness[i]) {
					t.Errorf("witness %d: actions %v, want %v", i, got, c.witness[i])
				}
				if r, ok := w.Region(); !ok || r != "us-west-2" {
					t.Errorf("witness %d: region %q %v", i, r, ok)
				}
			}
			var mrc MultiRegionConsistency
			if in.MultiRegionConsistency != nil {
				mrc = *in.MultiRegionConsistency
			}
			if mrc != c.mrc {
				t.Errorf("MultiRegionConsistency %q, want %q", mrc, c.mrc)
			}
		})
	}

	in := decodeUpdateTable(t, cases[5].body)
	u := in.ReplicaUpdates[0].Update
	if *u.ProvisionedThroughputOverride.ReadCapacityUnits != 7 || *u.OnDemandThroughputOverride.MaxReadRequestUnits != 9 ||
		*u.TableClassOverride != TableClassStandardInfrequentAccess || *u.KMSMasterKeyId != "alias/k" ||
		*u.GlobalSecondaryIndexes[0].IndexName != "g1" || *u.GlobalSecondaryIndexes[0].ProvisionedThroughputOverride.ReadCapacityUnits != 3 {
		t.Errorf("Update overrides decoded as %+v", u)
	}
	if d := in.ReplicaUpdates[0].Disassociate; d != nil {
		t.Errorf("Disassociate %+v", d)
	}
	dis := decodeUpdateTable(t, cases[4].body).ReplicaUpdates[0].Disassociate
	if dis.DisassociationMode == nil || *dis.DisassociationMode != DisassociationModeWaitForReplication {
		t.Errorf("DisassociationMode %v", dis.DisassociationMode)
	}
}

// An empty list is not an absent one (the model's min 1 refuses the first,
// the second is no change at all), in both directions.
func TestGlobalTablesListPresence(t *testing.T) {
	absent := decodeUpdateTable(t, `{"TableName":"t"}`)
	empty := decodeUpdateTable(t, `{"TableName":"t","ReplicaUpdates":[],"GlobalTableWitnessUpdates":[]}`)
	if absent.ReplicaUpdates != nil || absent.GlobalTableWitnessUpdates != nil {
		t.Error("absent lists decoded non-nil")
	}
	if empty.ReplicaUpdates == nil || len(empty.ReplicaUpdates) != 0 || empty.GlobalTableWitnessUpdates == nil {
		t.Error("empty lists decoded nil")
	}
	for _, v := range []*UpdateTableInput{absent, empty} {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var back UpdateTableInput
		if err := Unmarshal(b, &back); err != nil {
			t.Fatal(err)
		}
		if (back.ReplicaUpdates == nil) != (v.ReplicaUpdates == nil) {
			t.Errorf("%s: presence of ReplicaUpdates lost", b)
		}
	}
	// Member names are case-sensitive: "replicaUpdates" is an unknown member.
	if in := decodeUpdateTable(t, `{"TableName":"t","replicaUpdates":[{"Create":{"RegionName":"x"}}]}`); in.ReplicaUpdates != nil {
		t.Error("replicaUpdates filled ReplicaUpdates")
	}
}

// A replica's DescribeTable, with every global tables member, round-trips:
// ReplicaStatusPercentProgress is a string, dates are epoch seconds.
func TestGlobalTablesReplicaDescription(t *testing.T) {
	raw := []byte(`{"Table":{"TableName":"users","TableStatus":"ACTIVE","GlobalTableVersion":"2019.11.21",
	"MultiRegionConsistency":"STRONG","DisassociationProtectionEnabled":true,
	"GlobalTableSettingsReplicationMode":"ENABLED_WITH_OVERRIDES",
	"GlobalTableWitnesses":[{"RegionName":"us-west-2","WitnessStatus":"ACTIVE"}],
	"Replicas":[
	 {"RegionName":"us-east-1","ReplicaStatus":"ACTIVE","ReplicaArn":"arn:aws:dynamodb:us-east-1:123456789012:table/users"},
	 {"RegionName":"us-east-2","ReplicaStatus":"CREATING","ReplicaStatusDescription":"Copying data",
	  "ReplicaStatusPercentProgress":"42","KMSMasterKeyId":"arn:aws:kms:us-east-2:123456789012:key/k",
	  "ProvisionedThroughputOverride":{"ReadCapacityUnits":5},"OnDemandThroughputOverride":{"MaxReadRequestUnits":100},
	  "GlobalSecondaryIndexes":[{"IndexName":"g","ProvisionedThroughputOverride":{"ReadCapacityUnits":2}}],
	  "ReplicaInaccessibleDateTime":1797849348.257,
	  "ReplicaTableClassSummary":{"TableClass":"STANDARD","LastUpdateDateTime":1797849348.257},
	  "GlobalTableSettingsReplicationMode":"ENABLED_WITH_OVERRIDES"}]}}`)
	var out DescribeTableOutput
	roundTrip(t, raw, &out)
	td := out.Table
	if *td.GlobalTableVersion != GlobalTableVersion2019 || *td.MultiRegionConsistency != MultiRegionConsistencyStrong {
		t.Errorf("version %v consistency %v", *td.GlobalTableVersion, *td.MultiRegionConsistency)
	}
	if w := td.GlobalTableWitnesses[0]; *w.WitnessStatus != WitnessStatusActive || *w.RegionName != "us-west-2" {
		t.Errorf("witness %+v", w)
	}
	r := td.Replicas[1]
	if *r.ReplicaStatus != ReplicaStatusCreating || *r.ReplicaStatusPercentProgress != "42" ||
		r.ReplicaInaccessibleDateTime == nil || *r.ReplicaTableClassSummary.TableClass != TableClassStandard {
		t.Errorf("replica %+v", r)
	}
	if !slices.Contains(ReplicaStatus("").Values(), ReplicaStatusReplicationNotAuthorized) ||
		len(ReplicaStatus("").Values()) != 10 {
		t.Errorf("ReplicaStatus values %v", ReplicaStatus("").Values())
	}
}

// Version 2017.11.29 bodies: CreateGlobalTable, UpdateGlobalTable,
// DescribeGlobalTable's answer (AWS developer guide example, with the date
// as the wire's epoch seconds), UpdateGlobalTableSettings and the
// auto scaling operations.
func TestGlobalTables2017Bodies(t *testing.T) {
	var cg CreateGlobalTableInput
	roundTrip(t, []byte(`{"GlobalTableName":"users","ReplicationGroup":[{"RegionName":"us-west-2"},{"RegionName":"us-east-2"}]}`), &cg)
	if len(cg.ReplicationGroup) != 2 || *cg.ReplicationGroup[1].RegionName != "us-east-2" {
		t.Errorf("ReplicationGroup %+v", cg.ReplicationGroup)
	}

	var ug UpdateGlobalTableInput
	roundTrip(t, []byte(`{"GlobalTableName":"users","ReplicaUpdates":[{"Create":{"RegionName":"eu-west-1"}},{"Delete":{"RegionName":"us-east-2"}}]}`), &ug)
	if a := ug.ReplicaUpdates[0].Actions(); !slices.Equal(a, []string{"Create"}) {
		t.Errorf("actions %v", a)
	}
	if r, ok := ug.ReplicaUpdates[1].Region(); !ok || r != "us-east-2" {
		t.Errorf("region %q", r)
	}
	if r, ok := (ReplicaUpdate{}).Region(); ok || r != "" {
		t.Errorf("empty ReplicaUpdate region %q %v", r, ok)
	}

	var dg DescribeGlobalTableOutput
	roundTrip(t, []byte(`{"GlobalTableDescription":{"ReplicationGroup":[{"RegionName":"us-west-2"},{"RegionName":"us-east-2"}],
	"GlobalTableArn":"arn:aws:dynamodb::123456789012:global-table/users","CreationDateTime":1749578153.63,
	"GlobalTableStatus":"ACTIVE","GlobalTableName":"users"}}`), &dg)
	if !IsGlobalTableARN(*dg.GlobalTableDescription.GlobalTableArn) || *dg.GlobalTableDescription.GlobalTableStatus != GlobalTableStatusActive {
		t.Errorf("description %+v", dg.GlobalTableDescription)
	}

	var us UpdateGlobalTableSettingsInput
	roundTrip(t, []byte(`{"GlobalTableName":"users","GlobalTableBillingMode":"PROVISIONED","GlobalTableProvisionedWriteCapacityUnits":10,
	"GlobalTableProvisionedWriteCapacityAutoScalingSettingsUpdate":{"MinimumUnits":5,"MaximumUnits":50,"AutoScalingDisabled":false,
	 "AutoScalingRoleArn":"arn:aws:iam::123456789012:role/r","ScalingPolicyUpdate":{"PolicyName":"p",
	 "TargetTrackingScalingPolicyConfiguration":{"TargetValue":70.0,"ScaleInCooldown":60,"ScaleOutCooldown":60,"DisableScaleIn":false}}},
	"GlobalTableGlobalSecondaryIndexSettingsUpdate":[{"IndexName":"g","ProvisionedWriteCapacityUnits":10}],
	"ReplicaSettingsUpdate":[{"RegionName":"us-west-2","ReplicaProvisionedReadCapacityUnits":20,"ReplicaTableClass":"STANDARD",
	 "ReplicaGlobalSecondaryIndexSettingsUpdate":[{"IndexName":"g","ProvisionedReadCapacityUnits":4}]}]}`), &us)
	if *us.GlobalTableProvisionedWriteCapacityAutoScalingSettingsUpdate.ScalingPolicyUpdate.TargetTrackingScalingPolicyConfiguration.TargetValue != 70 {
		t.Error("TargetValue")
	}

	var ds DescribeGlobalTableSettingsOutput
	roundTrip(t, []byte(`{"GlobalTableName":"users","ReplicaSettings":[{"RegionName":"us-west-2","ReplicaStatus":"ACTIVE",
	"ReplicaBillingModeSummary":{"BillingMode":"PROVISIONED"},"ReplicaProvisionedReadCapacityUnits":20,"ReplicaProvisionedWriteCapacityUnits":10,
	"ReplicaGlobalSecondaryIndexSettings":[{"IndexName":"g","IndexStatus":"ACTIVE","ProvisionedReadCapacityUnits":4,"ProvisionedWriteCapacityUnits":10}]}]}`), &ds)

	var ua UpdateTableReplicaAutoScalingInput
	roundTrip(t, []byte(`{"TableName":"users","ProvisionedWriteCapacityAutoScalingUpdate":{"MinimumUnits":1,"MaximumUnits":10,
	 "ScalingPolicyUpdate":{"TargetTrackingScalingPolicyConfiguration":{"TargetValue":70.0}}},
	"ReplicaUpdates":[{"RegionName":"us-west-2","ReplicaProvisionedReadCapacityAutoScalingUpdate":{"MinimumUnits":2,"MaximumUnits":20}}]}`), &ua)

	var da DescribeTableReplicaAutoScalingOutput
	roundTrip(t, []byte(`{"TableAutoScalingDescription":{"TableName":"users","TableStatus":"ACTIVE","Replicas":[{"RegionName":"us-west-2",
	"ReplicaStatus":"ACTIVE","ReplicaProvisionedReadCapacityAutoScalingSettings":{"MinimumUnits":2,"MaximumUnits":20,"AutoScalingDisabled":false}}]}}`), &da)

	var lg ListGlobalTablesOutput
	roundTrip(t, []byte(`{"GlobalTables":[{"GlobalTableName":"users","ReplicationGroup":[{"RegionName":"us-west-2"}]}],"LastEvaluatedGlobalTableName":"users"}`), &lg)
}

func TestGlobalTablesHelpers(t *testing.T) {
	for _, n := range RepAttributes() {
		if !IsRepAttribute(n) {
			t.Errorf("IsRepAttribute(%q) false", n)
		}
	}
	for _, n := range []string{"aws:rep", "aws:rep:", "AWS:REP:DELETING", "aws:rep:updatetime ", "pk"} {
		if IsRepAttribute(n) {
			t.Errorf("IsRepAttribute(%q) true", n)
		}
	}
	if got := GlobalTableARN("", "123456789012", "users"); got != "arn:aws:dynamodb::123456789012:global-table/users" {
		t.Errorf("GlobalTableARN %q", got)
	}
	for s, want := range map[string]bool{
		"arn:aws:dynamodb::123456789012:global-table/users":          true,
		"arn:aws-cn:dynamodb::123456789012:global-table/users":       true,
		"arn:aws:dynamodb:us-east-1:123456789012:global-table/users": false,
		"arn:aws:dynamodb::123456789012:global-table/":               false,
		"arn:aws:dynamodb::123456789012:global-table/users/x":        false,
		"arn:aws:dynamodb::123456789012:table/users":                 false,
	} {
		if IsGlobalTableARN(s) != want {
			t.Errorf("IsGlobalTableARN(%q) != %v", s, want)
		}
	}
	if len(MRSCRegions()) != 15 || !slices.Contains(MRSCRegions(), "eu-south-2") {
		t.Errorf("MRSCRegions %v", MRSCRegions())
	}
	var w GlobalTableWitnessGroupUpdate
	if a, _ := w.Region(); a != "" || w.Actions() != nil {
		t.Error("empty witness update")
	}
	var g ReplicationGroupUpdate
	if r, ok := g.Region(); ok || r != "" || g.Actions() != nil {
		t.Error("empty ReplicationGroupUpdate")
	}
}

// The request bodies recorded on DynamoDB Local by
// test/globaltables/spec_probe.py decode into their struct when every member
// has its model type, and fail when one does not (the "-wrong-type" and
// "ut-ser-" cases, where dynafdb answers SerializationException).
func TestGlobalTablesProbeBodies(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "test", "globaltables", "testdata", "local.json"))
	if err != nil {
		t.Fatal(err)
	}
	var golden struct {
		Cases []struct {
			ID   string          `json:"id"`
			Op   string          `json:"op"`
			Body json.RawMessage `json:"body"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatal(err)
	}
	wrong := func(id string) bool {
		for _, p := range []string{"-wrong-type", "ut-ser-", "ct-src-source-arn-number"} {
			if len(id) >= len(p) && (id[len(id)-len(p):] == p || id[:len(p)] == p) {
				return true
			}
		}
		return false
	}
	n := 0
	for _, c := range golden.Cases {
		var body string
		if json.Unmarshal(c.Body, &body) == nil || string(c.Body) == "null" {
			continue // a raw (malformed or empty) body
		}
		op, ok := LookupOperation(string(ServiceDynamoDB) + "." + c.Op)
		if !ok {
			t.Fatalf("%s: unknown operation %s", c.ID, c.Op)
		}
		in := op.NewInput()
		err := Unmarshal(c.Body, in)
		if wrong(c.ID) {
			// ut-ser-replica-create-throughput only has an unknown member
			// of the wrong type, which decoding ignores.
			if (err == nil) != (c.ID == "ut-ser-replica-create-throughput") {
				t.Errorf("%s: %s decoded into %T", c.ID, c.Body, in)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.ID, err)
			continue
		}
		n++
		if c.Op == "UpdateTable" {
			u := in.(*UpdateTableInput)
			for _, r := range u.ReplicaUpdates {
				_ = r.Actions()
			}
		}
		if reflect.ValueOf(in).Elem().IsZero() && string(c.Body) != "{}" {
			t.Errorf("%s: %s decoded to a zero %T", c.ID, c.Body, in)
		}
	}
	if n < 50 {
		t.Errorf("only %d bodies decoded", n)
	}
}
