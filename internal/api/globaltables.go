// This file holds what the global tables surface of the API needs beyond the
// generated structs: the version strings, the attribute names reserved by
// version 2017.11.29, the bounds the model puts on the replica and witness
// lists, and helpers to read the "one action per member" unions
// (ReplicationGroupUpdate, ReplicaUpdate, GlobalTableWitnessGroupUpdate).
// The request and response structs themselves (UpdateTableInput.ReplicaUpdates,
// TableDescription.Replicas, GlobalTableDescription, ...) are generated in
// ops_dynamodb_gen.go and shapes_gen.go. Semantics: docs/global-tables.md.

package api

import "strings"

// Values of TableDescription.GlobalTableVersion. DescribeTable reports
// "2019.11.21" on a replica of a current global table (AWS developer guide,
// "Determining the version of a global table"); a 2017.11.29 replica is
// recognised by DescribeGlobalTable succeeding instead.
const (
	GlobalTableVersion2017 = "2017.11.29"
	GlobalTableVersion2019 = "2019.11.21"
)

// Attributes that global tables version 2017.11.29 writes into every item of
// a replica (AWS developer guide, "Global tables: How it works": "Do not
// modify these attributes or create attributes with the same name").
// Version 2019.11.21 does not write them. DynamoDB Local accepts them as
// ordinary attribute names (test/globaltables/testdata/local.json, cases
// item-*-aws-rep).
const (
	AttrRepDeleting     = "aws:rep:deleting"
	AttrRepUpdateTime   = "aws:rep:updatetime"
	AttrRepUpdateRegion = "aws:rep:updateregion"
)

// RepAttributes returns the three aws:rep:* attribute names, in the order of
// the developer guide.
func RepAttributes() []string {
	return []string{AttrRepDeleting, AttrRepUpdateTime, AttrRepUpdateRegion}
}

// IsRepAttribute reports whether name is one of the aws:rep:* attributes of
// version 2017.11.29.
func IsRepAttribute(name string) bool {
	return name == AttrRepDeleting || name == AttrRepUpdateTime || name == AttrRepUpdateRegion
}

// Bounds of the botocore model (service-2.json 1.45.5) on the global tables
// members. Lists without a bound in the model have none here.
const (
	// UpdateTableInput.ReplicaUpdates (ReplicationGroupUpdateList): min 1.
	MinReplicaUpdates = 1
	// UpdateTableInput.GlobalTableWitnessUpdates
	// (GlobalTableWitnessGroupUpdateList): exactly 1.
	MinWitnessUpdates, MaxWitnessUpdates = 1, 1
	// Create/UpdateReplicationGroupMemberAction.GlobalSecondaryIndexes
	// (ReplicaGlobalSecondaryIndexList): min 1.
	MinReplicaGSIs = 1
	// UpdateGlobalTableSettingsInput.ReplicaSettingsUpdate: 1 to 50.
	MinReplicaSettingsUpdates, MaxReplicaSettingsUpdates = 1, 50
	// UpdateGlobalTableSettingsInput.GlobalTableGlobalSecondaryIndexSettingsUpdate
	// and ReplicaSettingsUpdate.ReplicaGlobalSecondaryIndexSettingsUpdate: 1 to 20.
	MinGSISettingsUpdates, MaxGSISettingsUpdates = 1, 20
	// UpdateTableReplicaAutoScalingInput.GlobalSecondaryIndexUpdates and
	// .ReplicaUpdates: min 1.
	MinAutoScalingUpdates = 1
	// ListGlobalTablesInput.Limit: min 1; 100 when absent (model
	// documentation).
	MinListGlobalTablesLimit, DefaultListGlobalTablesLimit = 1, 100
	// AutoScalingPolicyName: 1 to 256 characters of \p{Print}.
	MaxAutoScalingPolicyName = 256
	// AutoScalingRoleArn: 1 to 1600 characters.
	MaxAutoScalingRoleArn = 1600
)

// MRSCParticipants is the number of Regions of a global table with
// multi-Region strong consistency: three replicas, or two replicas and one
// witness (AWS developer guide, "Multi-Region strong consistency").
const MRSCParticipants = 3

// MRSCRegions lists the Regions the developer guide accepts for MRSC
// replicas and witnesses (page read on 22/12/2026: any three of these 15,
// across continents included; the model documentation of
// CreateGlobalTableWitnessGroupMemberAction still speaks of Region sets).
// dynafdb maps Region names to its own cells, so the list only documents
// the service; see docs/global-tables.md.
func MRSCRegions() []string {
	return []string{
		"us-east-1", "us-east-2", "us-west-2", "ca-central-1",
		"eu-west-1", "eu-west-2", "eu-west-3", "eu-central-1", "eu-north-1", "eu-south-2",
		"ap-northeast-1", "ap-northeast-2", "ap-northeast-3", "ap-south-1", "ap-southeast-1",
	}
}

// Names of the actions of a replica or witness update, as the members are
// named on the wire.
const (
	ActionCreate       = "Create"
	ActionUpdate       = "Update"
	ActionDelete       = "Delete"
	ActionDisassociate = "Disassociate"
)

// Actions returns the names of the actions set in u, in the order Create,
// Update, Delete, Disassociate. The model says each ReplicationGroupUpdate
// "contains exactly one action": a validation counts them (none, or more
// than one, is refused; the message is not verified, see
// docs/global-tables.md).
func (u ReplicationGroupUpdate) Actions() []string {
	var a []string
	if u.Create != nil {
		a = append(a, ActionCreate)
	}
	if u.Update != nil {
		a = append(a, ActionUpdate)
	}
	if u.Delete != nil {
		a = append(a, ActionDelete)
	}
	if u.Disassociate != nil {
		a = append(a, ActionDisassociate)
	}
	return a
}

// Region returns the RegionName of the first action set in u (in the order
// of Actions), and false when no action is set or its RegionName is absent.
func (u ReplicationGroupUpdate) Region() (string, bool) {
	switch {
	case u.Create != nil:
		return deref(u.Create.RegionName)
	case u.Update != nil:
		return deref(u.Update.RegionName)
	case u.Delete != nil:
		return deref(u.Delete.RegionName)
	case u.Disassociate != nil:
		return deref(u.Disassociate.RegionName)
	}
	return "", false
}

// Actions returns the names of the actions set in u (version 2017.11.29,
// UpdateGlobalTable), in the order Create, Delete.
func (u ReplicaUpdate) Actions() []string {
	var a []string
	if u.Create != nil {
		a = append(a, ActionCreate)
	}
	if u.Delete != nil {
		a = append(a, ActionDelete)
	}
	return a
}

// Region returns the RegionName of the first action set in u.
func (u ReplicaUpdate) Region() (string, bool) {
	switch {
	case u.Create != nil:
		return deref(u.Create.RegionName)
	case u.Delete != nil:
		return deref(u.Delete.RegionName)
	}
	return "", false
}

// Actions returns the names of the actions set in u, in the order Create,
// Delete.
func (u GlobalTableWitnessGroupUpdate) Actions() []string {
	var a []string
	if u.Create != nil {
		a = append(a, ActionCreate)
	}
	if u.Delete != nil {
		a = append(a, ActionDelete)
	}
	return a
}

// Region returns the RegionName of the first action set in u.
func (u GlobalTableWitnessGroupUpdate) Region() (string, bool) {
	switch {
	case u.Create != nil:
		return deref(u.Create.RegionName)
	case u.Delete != nil:
		return deref(u.Delete.RegionName)
	}
	return "", false
}

// GlobalTableARN returns the ARN of a global table of version 2017.11.29:
// arn:<partition>:dynamodb::<account>:global-table/<name>, without Region
// (AWS developer guide example "arn:aws:dynamodb::123456789012:global-table/users").
func GlobalTableARN(partition, account, name string) string {
	if partition == "" {
		partition = "aws"
	}
	return "arn:" + partition + ":dynamodb::" + account + ":global-table/" + name
}

// IsGlobalTableARN reports whether s has the shape of GlobalTableARN (empty
// Region, resource global-table/<name> with exactly one slash).
func IsGlobalTableARN(s string) bool {
	parts := strings.SplitN(s, ":", 6)
	if len(parts) != 6 || parts[0] != "arn" || parts[2] != "dynamodb" || parts[3] != "" {
		return false
	}
	name, ok := strings.CutPrefix(parts[5], "global-table/")
	return ok && name != "" && !strings.Contains(name, "/")
}

func deref(s *string) (string, bool) {
	if s == nil {
		return "", false
	}
	return *s, true
}
