package catalog

import (
	"fmt"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Limits of the control plane.
const (
	MaxLSI               = 5
	MaxGSI               = 20
	MaxProjectedNonKey   = 100
	MaxTableThroughput   = 40000
	MaxAccountThroughput = 80000
)

// A GSI key has up to 4 HASH and 4 RANGE attributes (multi-attribute keys).
const (
	MaxGSIHashKeys  = 4
	MaxGSIRangeKeys = 4
)

// ValidTableName reports whether s is a valid table or index name: 3 to 255
// characters among a-z, A-Z, 0-9, '_', '-' and '.'.
func ValidTableName(s string) bool {
	if len(s) < 3 || len(s) > 255 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !tableNameChar(s[i]) {
			return false
		}
	}
	return true
}

func tableNameChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.'
}

func tableNameChars(s string) bool {
	for i := 0; i < len(s); i++ {
		if !tableNameChar(s[i]) {
			return false
		}
	}
	return s != ""
}

// MsgTableNameRequired is the service's text for a TableName left out.
const MsgTableNameRequired = "The parameter 'TableName' is required but was not present in the request"

// NamePattern is the pattern the service prints for a table or index name.
const NamePattern = "[a-zA-Z0-9_.-]+"

// AddNameFaults adds to c the faults of a table or index name at member: its
// length (UTF-16 units), then its characters.
func AddNameFaults(c *protocol.Constraints, name, member string) {
	addNameFaults(c, name, utf16Len(name), member)
}

func addNameFaults(c *protocol.Constraints, name string, n int, member string) {
	switch {
	case n < 3:
		c.Value(name, member, protocol.MinLength(3))
	case n > 255:
		c.Value(name, member, protocol.MaxLength(255))
	}
	if !tableNameChars(name) {
		c.Value(name, member, protocol.Pattern(NamePattern))
	}
}

// NameLength is the length of a table name as the service counts it, in
// UTF-16 code units.
func NameLength(name string) int { return utf16Len(name) }

// CheckTableName validates a plain table name of the control plane (nil
// means absent). Catalog.ControlTableName also takes an ARN.
func CheckTableName(name *string) error {
	if name == nil {
		return validation(MsgTableNameRequired)
	}
	var c protocol.Constraints
	AddNameFaults(&c, *name, "tableName")
	return c.Err()
}

// CheckRequestTableName validates the TableName of an item operation, a name
// or an ARN, with the service's member constraints. A plain name out of 1 to
// 1024 characters has a fault of its own.
func CheckRequestTableName(name *string) error {
	if name == nil {
		return validation(MsgTableNameRequired)
	}
	var c protocol.Constraints
	if !AddNameBounds(&c, *name, "TableName") {
		AddRequestNameFaults(&c, *name, "tableName")
	}
	return c.Err()
}

// AddNameBounds adds to c the fault of a TableName that is empty or over
// 1024 characters and reports whether there is one. The service checks these
// bounds before any other constraint of a request.
func AddNameBounds(c *protocol.Constraints, name, member string) bool {
	switch n := utf16Len(name); {
	case n == 0:
		c.At(member, protocol.MinLength(1))
	case n > 1024:
		c.At(member, protocol.MaxLength(1024))
	default:
		return false
	}
	return true
}

func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// billingMode returns the mode a request asks for, "" when it names none.
// TableThroughputMode is another name of BillingMode, which wins.
func billingMode(mode, throughputMode *api.BillingMode) string {
	switch {
	case mode != nil:
		return string(*mode)
	case throughputMode != nil:
		return string(*throughputMode)
	}
	return ""
}

const (
	msgUnitsOnDemand = "Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST"
	msgNoUnits       = "ReadCapacityUnits and WriteCapacityUnits must both be specified when BillingMode is PROVISIONED"
)

// maxUnits is the largest capacity the service reads at all.
const maxUnits = 1_000_000_000_000

// checkUnitBounds refuses a capacity of the table past maxUnits, the read
// units first (Amazon DynamoDB, ExtendDB suite,
// tests/test_capacity_figure_bounds.py). A figure is truncated and held to the
// bounds of a long when it is decoded, and at least 1 (members.go).
func checkUnitBounds(pt *api.ProvisionedThroughput) error {
	return checkUnits(pt, maxUnits, func(unit string, v int64) error {
		return validation(fmt.Sprintf("Given value %d for %s is out of bounds", v, unit))
	})
}

// checkMaxUnits refuses a capacity past the quota of a table (same tests).
func checkMaxUnits(pt *api.ProvisionedThroughput, region string) error {
	return checkUnits(pt, MaxTableThroughput, func(unit string, v int64) error {
		return protocol.NewLimitExceededException(fmt.Sprintf("The requested %s, %d, is above the per table maximum for the account in %s. Per table maximum: %d. "+
			"Refer to the Amazon DynamoDB Developer Guide for current limits and how to request higher limits.", unit, v, region, MaxTableThroughput))
	})
}

func checkUnits(pt *api.ProvisionedThroughput, limit int64, refuse func(unit string, v int64) error) error {
	switch {
	case pt == nil:
	case *pt.ReadCapacityUnits > limit:
		return refuse("ReadCapacityUnits", *pt.ReadCapacityUnits)
	case *pt.WriteCapacityUnits > limit:
		return refuse("WriteCapacityUnits", *pt.WriteCapacityUnits)
	}
	return nil
}

// projectedBudget refuses more than MaxProjectedNonKey projected attributes
// in the indexes of t.
func projectedBudget(t *Table) error {
	n := 0
	for _, ix := range t.Indexes() {
		n += len(ix.Projection.NonKey)
	}
	if n > MaxProjectedNonKey {
		return invalid(fmt.Sprintf("Number of projected attributes in all indexes exceeds limit of %d, number of projected attributes:%d", MaxProjectedNonKey, n))
	}
	return nil
}

func unusedDefinitions(t *Table, defs []api.AttributeDefinition) error {
	used := newHashSet(16)
	used.add(t.KeySchema.PartitionKey)
	if t.KeySchema.HasSortKey() {
		used.add(t.KeySchema.SortKey)
	}
	for _, ix := range t.Indexes() {
		for _, n := range ix.KeyNames() {
			used.add(n)
		}
	}
	switch {
	case used.n == len(defs):
		return nil
	case len(t.Indexes()) == 0:
		return invalid("Number of attributes in KeySchema does not exactly match number of attributes defined in AttributeDefinitions")
	}
	return invalid("Some AttributeDefinitions are not used. AttributeDefinitions: " + listing(sized(definedNames(defs))) + ", keys used: " + listing(used))
}

// validateCreate checks a CreateTable request and returns the descriptor
// without identity, prefix nor dates. The order is the service's (ExtendDB
// suite: tests/test_tag_check_order.py, test_table_enum_members.py,
// test_provisioned_gsi_throughput.py, test_key_schema_definitions.py,
// test_create_table_vector_index_checks.py): the name, the tags, the table
// class, each member on its own (members.go), the billing of the table, the
// encryption, the billing of the indexes, the key schemas (the table's, each
// LSI, each GSI), the names of the indexes, the projected attributes, the
// definitions nothing uses, the stream, the number of GSIs, the warm
// throughput; and last what dynafdb does not have.
func validateCreate(in *api.CreateTableInput, region string) (*Table, error) {
	if err := CheckTableName(in.TableName); err != nil {
		return nil, err
	}
	if err := checkTags(in.Tags); err != nil {
		return nil, err
	}
	if len(in.Tags) > MaxTags {
		return nil, validation(MsgTooManyTags)
	}
	if err := checkTableClass(in.TableClass); err != nil {
		return nil, err
	}
	if err := createMembers(in); err != nil {
		return nil, err
	}
	mode := billingMode(in.BillingMode, in.TableThroughputMode)
	if mode == "" {
		mode = BillingProvisioned
	}
	switch {
	case mode == BillingPayPerRequest && in.ProvisionedThroughput != nil:
		return nil, invalid(msgUnitsOnDemand)
	case mode == BillingProvisioned && in.ProvisionedThroughput == nil:
		return nil, invalid(msgNoUnits)
	}
	if err := checkSSE(in.SSESpecification); err != nil {
		return nil, err
	}
	if err := checkReservedTags(in.Tags); err != nil {
		return nil, err
	}
	if err := checkUnitBounds(in.ProvisionedThroughput); err != nil {
		return nil, err
	}
	if err := checkMaxUnits(in.ProvisionedThroughput, region); err != nil {
		return nil, err
	}
	for _, g := range in.GlobalSecondaryIndexes {
		if mode == BillingPayPerRequest && g.ProvisionedThroughput != nil {
			return nil, invalid("ProvisionedThroughput should not be specified for index: " + *g.IndexName + " when BillingMode is PAY_PER_REQUEST")
		}
		if err := checkMaxUnits(g.ProvisionedThroughput, region); err != nil {
			return nil, err
		}
	}

	t := &Table{Format: DescriptorFormat, Name: *in.TableName, Status: StatusActive, Billing: Billing{Mode: mode}}
	if pt := in.ProvisionedThroughput; pt != nil {
		t.Billing.Read, t.Billing.Write = *pt.ReadCapacityUnits, *pt.WriteCapacityUnits
	}
	hash, rng, err := checkKeys(in.KeySchema, in.AttributeDefinitions, keyRules{max: 2, first: true})
	if err != nil {
		return nil, err
	}
	t.KeySchema = pairSchema(hash, rng)
	for _, d := range in.AttributeDefinitions {
		t.AttributeDefinitions = append(t.AttributeDefinitions, AttributeDefinition{Name: *d.AttributeName, Type: string(*d.AttributeType)})
	}
	if err := createLSIs(t, in); err != nil {
		return nil, err
	}
	if in.GlobalSecondaryIndexes != nil && len(in.GlobalSecondaryIndexes) == 0 {
		return nil, invalid("List of GlobalSecondaryIndexes is empty")
	}
	for _, g := range in.GlobalSecondaryIndexes {
		if mode == BillingProvisioned && g.ProvisionedThroughput == nil {
			return nil, invalid("ProvisionedThroughput is not specified for index: " + *g.IndexName)
		}
		ix, err := newGSI(g.IndexName, g.KeySchema, g.Projection, in.AttributeDefinitions, keyRules{max: MaxGSIHashKeys + MaxGSIRangeKeys, index: true})
		if err != nil {
			return nil, err
		}
		ix.setUnits(g.ProvisionedThroughput, g.OnDemandThroughput)
		ix.Status, ix.Num = StatusActive, t.NextIndexNum
		t.NextIndexNum++
		t.GSIs = append(t.GSIs, ix)
	}
	names := map[string]bool{}
	for _, ix := range t.Indexes() {
		if names[ix.Name] {
			return nil, invalid("Duplicate index name: " + ix.Name)
		}
		names[ix.Name] = true
	}
	if in.VectorIndexes != nil && len(in.VectorIndexes) == 0 {
		return nil, invalid("List of VectorIndexes is empty")
	}
	if err := projectedBudget(t); err != nil {
		return nil, err
	}
	if len(in.VectorIndexes) == 0 { // their keys use definitions too
		if err := unusedDefinitions(t, in.AttributeDefinitions); err != nil {
			return nil, err
		}
	}
	if s := in.StreamSpecification; s != nil {
		switch {
		case *s.StreamEnabled && s.StreamViewType == nil:
			return nil, invalid("Table is being created with a stream enabled, UpdateViewType is required")
		case !*s.StreamEnabled && s.StreamViewType != nil:
			return nil, invalid(msgStreamOffView)
		case *s.StreamEnabled:
			t.Stream = Stream{Enabled: true, ViewType: string(*s.StreamViewType)}
		}
	}
	if len(t.GSIs) > MaxGSI {
		return nil, invalid(MsgTooManyGSI)
	}
	if t.Warm, err = createWarm(in.WarmThroughput, "table", mode, t.Billing.Read, t.Billing.Write); err != nil {
		return nil, err
	}
	for i, g := range in.GlobalSecondaryIndexes {
		ix := t.GSIs[i]
		if ix.Warm, err = createWarm(g.WarmThroughput, "index "+ix.Name, mode, ix.Read, ix.Write); err != nil {
			return nil, err
		}
	}
	switch {
	case len(in.VectorIndexes) > 0:
		return nil, validation(MsgNoVectorIndex)
	case in.ResourcePolicy != nil:
		return nil, validation(MsgNoResourcePolicy)
	}
	if err := CheckKMSKey(in.SSESpecification); err != nil {
		return nil, err
	}
	t.OnDemand = onDemand(in.OnDemandThroughput)
	t.DeletionProtection = in.DeletionProtectionEnabled != nil && *in.DeletionProtectionEnabled
	if in.TableClass != nil {
		t.TableClass = string(*in.TableClass)
	}
	t.SSE = sseType(in.SSESpecification)
	t.Tags = tagsOf(in.Tags)
	return t, nil
}

func createLSIs(t *Table, in *api.CreateTableInput) error {
	ks := t.KeySchema
	switch {
	case in.LocalSecondaryIndexes == nil:
		return nil
	case len(in.LocalSecondaryIndexes) == 0:
		return invalid("List of LocalSecondaryIndexes is empty")
	case !ks.HasSortKey():
		return invalid("Table KeySchema does not have a range key, which is required when specifying a LocalSecondaryIndex")
	case len(in.LocalSecondaryIndexes) > MaxLSI:
		return invalid(fmt.Sprintf("Number of LocalSecondaryIndexes exceeds per-table limit of %d", MaxLSI))
	}
	for _, l := range in.LocalSecondaryIndexes {
		hash, rng, err := checkKeys(l.KeySchema, in.AttributeDefinitions, keyRules{max: 2, index: true})
		if err != nil {
			return err
		}
		iks := pairSchema(hash, rng)
		if !iks.HasSortKey() {
			return invalid("Index KeySchema does not have a range key for index: " + *l.IndexName)
		}
		if iks.PartitionKey != ks.PartitionKey {
			return invalid("Index KeySchema does not have the same leading hash key as table KeySchema for index: " + *l.IndexName +
				". index hash key: " + iks.PartitionKey + ", table hash key: " + ks.PartitionKey)
		}
		proj, err := checkProjection(l.Projection)
		if err != nil {
			return err
		}
		t.LSIs = append(t.LSIs, &Index{Name: *l.IndexName, Num: t.NextIndexNum, KeySchema: iks, Projection: proj, Status: StatusActive})
		t.NextIndexNum++
	}
	return nil
}

// newGSI returns the GSI a CreateTable or UpdateTable request describes. Its
// key has up to MaxGSIHashKeys HASH then MaxGSIRangeKeys RANGE attributes.
func newGSI(name *string, ks []api.KeySchemaElement, p *api.Projection, defs []api.AttributeDefinition, r keyRules) (*Index, error) {
	hash, rng, err := checkKeys(ks, defs, r)
	if err != nil {
		return nil, err
	}
	proj, err := checkProjection(p)
	if err != nil {
		return nil, err
	}
	ix := &Index{Name: *name, Global: true, KeySchema: pairSchema(hash, rng), Projection: proj}
	if len(hash) > 1 || len(rng) > 1 {
		ix.Multi = &MultiKey{Hash: hash, Range: rng}
	}
	return ix, nil
}

func (ix *Index) setUnits(pt *api.ProvisionedThroughput, od *api.OnDemandThroughput) {
	if pt != nil {
		ix.Read, ix.Write = *pt.ReadCapacityUnits, *pt.WriteCapacityUnits
	}
	if od != nil {
		ix.OnDemand = onDemand(od)
	}
}

func onDemand(o *api.OnDemandThroughput) *OnDemand {
	if o == nil {
		return nil
	}
	od := &OnDemand{}
	if o.MaxReadRequestUnits != nil {
		od.MaxRead = *o.MaxReadRequestUnits
	}
	if o.MaxWriteRequestUnits != nil {
		od.MaxWrite = *o.MaxWriteRequestUnits
	}
	return od
}
