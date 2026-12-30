package catalog

import (
	"strings"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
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

// CheckTableName validates a TableName member (nil means absent).
func CheckTableName(name *string) error {
	if name == nil || !ValidTableName(*name) {
		return validation(MsgInvalidName)
	}
	return nil
}

// MsgTableNameRequired is the service's text for a TableName left out.
const MsgTableNameRequired = "The parameter 'TableName' is required but was not present in the request"

// tableNamePattern is the pattern the service prints for a table name.
const tableNamePattern = "[a-zA-Z0-9_.-]+"

// CheckRequestTableName validates the TableName of a data plane operation
// (once resolved, ResolveTableName) with the service's member constraints:
// the length and the characters are reported together.
func CheckRequestTableName(name *string) error {
	if name == nil {
		return validation(MsgTableNameRequired)
	}
	var c protocol.Constraints
	switch n := len(*name); {
	case n == 0:
		c.At("TableName", protocol.MinLength(1))
		return c.Err()
	case n > 1024:
		c.At("TableName", protocol.MaxLength(1024))
		return c.Err()
	case n < 3:
		c.Value(*name, "tableName", protocol.MinLength(3))
	case n > 255:
		c.Value(*name, "tableName", protocol.MaxLength(255))
	}
	for i := 0; i < len(*name); i++ {
		if !tableNameChar((*name)[i]) {
			c.Value(*name, "tableName", protocol.Pattern(tableNamePattern))
			break
		}
	}
	return c.Err()
}

func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// parseKeySchema checks a table or index KeySchema and returns it with the
// attribute types left unset.
func parseKeySchema(ks []api.KeySchemaElement) (types.KeySchema, error) {
	var out types.KeySchema
	if len(ks) == 0 {
		return out, validation(MsgNoKeySchema)
	}
	return checkKeySchemaElements(ks)
}

// checkKeySchemaElements is parseKeySchema once the schema is known to be
// non-empty (CreateTable checks AttributeDefinitions in between).
func checkKeySchemaElements(ks []api.KeySchemaElement) (types.KeySchema, error) {
	var out types.KeySchema
	if len(ks) > 2 {
		return out, validation(MsgKeySchemaTooBig)
	}
	for _, e := range ks {
		if e.AttributeName == nil {
			return out, validation(MsgAttrNameMissing)
		}
		if n := len(*e.AttributeName); n == 0 || n > 255 {
			return out, validation(MsgKeyNameLength)
		}
		if e.KeyType == nil {
			return out, validation(MsgKeyTypeMissing)
		}
	}
	hashes := 0
	for _, e := range ks {
		if *e.KeyType == "HASH" {
			hashes++
		}
	}
	switch {
	case hashes == 0:
		return out, validation(MsgNoHashKey)
	case hashes > 1:
		return out, validation(MsgTooManyHashKeys)
	case *ks[0].KeyType != "HASH":
		return out, validation(MsgKeyOrder)
	}
	out.PartitionKey = *ks[0].AttributeName
	if len(ks) == 2 {
		if *ks[1].KeyType != "RANGE" {
			return out, validation(MsgNoHashKey)
		}
		if *ks[1].AttributeName == out.PartitionKey {
			return out, validation(MsgSameKeyName)
		}
		out.SortKey = *ks[1].AttributeName
	}
	return out, nil
}

// parseAttributeDefinitions checks AttributeDefinitions (present, names and
// types, no duplicates) and returns name -> kind.
func parseAttributeDefinitions(defs []api.AttributeDefinition) ([]AttributeDefinition, map[string]types.Kind, error) {
	if len(defs) == 0 {
		return nil, nil, validation(MsgNoAttributes)
	}
	out := make([]AttributeDefinition, 0, len(defs))
	kinds := make(map[string]types.Kind, len(defs))
	for _, d := range defs {
		if d.AttributeName == nil {
			return nil, nil, validation(MsgAttrNameMissing)
		}
		if d.AttributeType == nil {
			return nil, nil, validation(MsgAttrTypeMissing)
		}
		t := string(*d.AttributeType)
		if t != "S" && t != "N" && t != "B" {
			return nil, nil, validation(MsgAttrTypeEnum)
		}
		if n := len(*d.AttributeName); n == 0 || n > 255 {
			return nil, nil, validation(MsgKeyNameLength)
		}
		if _, dup := kinds[*d.AttributeName]; dup {
			return nil, nil, validation(MsgDuplicateAttr)
		}
		kinds[*d.AttributeName] = types.KindFromString(t)
		out = append(out, AttributeDefinition{Name: *d.AttributeName, Type: t})
	}
	return out, kinds, nil
}

func parseProjection(p *api.Projection) (Projection, error) {
	if p == nil || p.ProjectionType == nil {
		return Projection{}, validation(MsgNoProjection)
	}
	t := string(*p.ProjectionType)
	switch t {
	case ProjectAll, ProjectKeysOnly:
		if len(p.NonKeyAttributes) > 0 {
			return Projection{}, validation(MsgNonKeyNotInclude)
		}
	case ProjectInclude:
		if len(p.NonKeyAttributes) == 0 {
			return Projection{}, validation(MsgIncludeNeedsAttrs)
		}
		seen := map[string]bool{}
		for _, a := range p.NonKeyAttributes {
			if n := len(a); n == 0 || n > 255 {
				return Projection{}, validation(MsgKeyNameLength)
			}
			if seen[a] {
				return Projection{}, validation(MsgDuplicateAttr)
			}
			seen[a] = true
		}
	default:
		return Projection{}, validation(MsgProjectionType)
	}
	return Projection{Type: t, NonKey: append([]string(nil), p.NonKeyAttributes...)}, nil
}

func checkThroughput(pt *api.ProvisionedThroughput) (r, w int64, err error) {
	if pt.ReadCapacityUnits == nil || pt.WriteCapacityUnits == nil || *pt.ReadCapacityUnits < 1 || *pt.WriteCapacityUnits < 1 {
		return 0, 0, validation(MsgThroughputAtLeast1)
	}
	if *pt.ReadCapacityUnits > MaxTableThroughput || *pt.WriteCapacityUnits > MaxTableThroughput {
		return 0, 0, validation(MsgThroughputTooHigh)
	}
	return *pt.ReadCapacityUnits, *pt.WriteCapacityUnits, nil
}

func parseStreamSpec(s *api.StreamSpecification) (Stream, error) {
	if s == nil {
		return Stream{}, nil
	}
	if s.StreamEnabled == nil {
		return Stream{}, validation(MsgStreamEnabledNull)
	}
	if *s.StreamEnabled {
		if s.StreamViewType == nil || *s.StreamViewType == "" {
			return Stream{}, validation(MsgStreamViewMissing)
		}
		switch v := string(*s.StreamViewType); v {
		case "NEW_IMAGE", "OLD_IMAGE", "NEW_AND_OLD_IMAGES", "KEYS_ONLY":
			return Stream{Enabled: true, ViewType: v}, nil
		default:
			return Stream{}, enumErr(v, "streamSpecification.streamViewType", "NEW_IMAGE, OLD_IMAGE, NEW_AND_OLD_IMAGES, KEYS_ONLY")
		}
	}
	if s.StreamViewType != nil {
		return Stream{}, validation(MsgStreamViewWhenOff)
	}
	return Stream{}, nil
}

func parseBillingMode(b *api.BillingMode) (string, error) {
	if b == nil {
		return BillingProvisioned, nil
	}
	switch m := string(*b); m {
	case BillingProvisioned, BillingPayPerRequest:
		return m, nil
	default:
		return "", enumErr(m, "billingMode", "PROVISIONED, PAY_PER_REQUEST")
	}
}

// validateCreate checks a CreateTable request in DynamoDB's order and
// returns the descriptor without identity, prefix nor dates.
func validateCreate(in *api.CreateTableInput) (*Table, error) {
	if err := CheckTableName(in.TableName); err != nil {
		return nil, err
	}
	if len(in.KeySchema) == 0 {
		return nil, validation(MsgNoKeySchema)
	}
	if len(in.AttributeDefinitions) == 0 {
		return nil, validation(MsgNoAttributes)
	}
	ks, err := checkKeySchemaElements(in.KeySchema)
	if err != nil {
		return nil, err
	}
	defs, kinds, err := parseAttributeDefinitions(in.AttributeDefinitions)
	if err != nil {
		return nil, err
	}
	var ok bool
	if ks.PartitionKind, ok = kinds[ks.PartitionKey]; !ok {
		return nil, validation(MsgHashNotDefined)
	}
	if ks.HasSortKey() {
		if ks.SortKind, ok = kinds[ks.SortKey]; !ok {
			return nil, validation(MsgRangeNotDefined)
		}
	}
	mode, err := parseBillingMode(in.BillingMode)
	if err != nil {
		return nil, err
	}
	t := &Table{
		Format:               DescriptorFormat,
		Name:                 *in.TableName,
		Status:               StatusActive,
		AttributeDefinitions: defs,
		KeySchema:            ks,
		Billing:              Billing{Mode: mode},
	}
	used := map[string]bool{ks.PartitionKey: true, ks.SortKey: true}
	delete(used, "")
	projected := 0

	// Local secondary indexes.
	if len(in.LocalSecondaryIndexes) > 0 {
		if !ks.HasSortKey() {
			return nil, validation(MsgLSIOnHashTable)
		}
		if len(in.LocalSecondaryIndexes) > MaxLSI {
			return nil, validation(MsgTooManyLSI)
		}
		names := map[string]bool{}
		for _, l := range in.LocalSecondaryIndexes {
			if l.IndexName == nil || !ValidTableName(*l.IndexName) {
				return nil, validation(MsgInvalidName)
			}
			iks, err := parseKeySchema(l.KeySchema)
			if err != nil {
				return nil, err
			}
			if !iks.HasSortKey() {
				return nil, validation(MsgLSINoRange)
			}
			if iks.PartitionKey != ks.PartitionKey {
				return nil, validation(MsgLSISameHash)
			}
			iks.PartitionKind = ks.PartitionKind
			if iks.SortKind, ok = kinds[iks.SortKey]; !ok {
				return nil, validation(MsgLSIRangeUndefined)
			}
			proj, err := parseProjection(l.Projection)
			if err != nil {
				return nil, err
			}
			if names[*l.IndexName] {
				return nil, validation(MsgDupLSI)
			}
			names[*l.IndexName] = true
			used[iks.SortKey] = true
			projected += len(proj.NonKey)
			t.LSIs = append(t.LSIs, &Index{Name: *l.IndexName, Num: t.NextIndexNum, KeySchema: iks, Projection: proj, Status: StatusActive})
			t.NextIndexNum++
		}
	}

	// Global secondary indexes.
	if in.GlobalSecondaryIndexes != nil {
		if len(in.GlobalSecondaryIndexes) == 0 {
			return nil, validation(MsgGSIListEmpty)
		}
		if len(in.GlobalSecondaryIndexes) > MaxGSI {
			return nil, validation(MsgTooManyGSI)
		}
		names := map[string]bool{}
		for _, g := range in.GlobalSecondaryIndexes {
			ix, err := parseGSI(g.IndexName, g.KeySchema, g.Projection, kinds)
			if err != nil {
				return nil, err
			}
			if names[ix.Name] {
				return nil, validation(MsgDupGSI)
			}
			names[ix.Name] = true
			for _, l := range t.LSIs {
				if l.Name == ix.Name {
					return nil, validation(MsgLSIGSISameName)
				}
			}
			if mode == BillingProvisioned && g.ProvisionedThroughput == nil {
				return nil, validation(MsgNoProvisionedGSI)
			}
			if g.ProvisionedThroughput != nil { // kept even on demand, as DynamoDB Local does
				if ix.Read, ix.Write, err = checkThroughput(g.ProvisionedThroughput); err != nil {
					return nil, err
				}
			}
			ix.OnDemand = onDemand(g.OnDemandThroughput)
			for _, n := range ix.KeyNames() {
				used[n] = true
			}
			projected += len(ix.Projection.NonKey)
			ix.Num = t.NextIndexNum
			t.NextIndexNum++
			t.GSIs = append(t.GSIs, ix)
		}
	}
	if projected > MaxProjectedNonKey {
		return nil, validation(MsgTooManyProjected)
	}
	if len(used) != len(defs) {
		return nil, validation(MsgAttrCountMismatch)
	}

	// Capacity.
	if mode == BillingProvisioned {
		if in.ProvisionedThroughput == nil {
			return nil, validation(MsgNoProvisioned)
		}
		if t.Billing.Read, t.Billing.Write, err = checkThroughput(in.ProvisionedThroughput); err != nil {
			return nil, err
		}
	}
	t.OnDemand = onDemand(in.OnDemandThroughput)

	if t.Stream, err = parseStreamSpec(in.StreamSpecification); err != nil {
		return nil, err
	}
	if in.DeletionProtectionEnabled != nil {
		t.DeletionProtection = *in.DeletionProtectionEnabled
	}
	if in.TableClass != nil {
		switch c := string(*in.TableClass); c {
		case "STANDARD", "STANDARD_INFREQUENT_ACCESS":
			t.TableClass = c
		default:
			return nil, enumErr(c, "tableClass", "STANDARD, STANDARD_INFREQUENT_ACCESS")
		}
	}
	if t.Tags, err = parseTags(in.Tags); err != nil {
		return nil, err
	}
	return t, nil
}

func parseGSI(name *string, ksIn []api.KeySchemaElement, projIn *api.Projection, kinds map[string]types.Kind) (*Index, error) {
	if name == nil || !ValidTableName(*name) {
		return nil, validation(MsgInvalidName)
	}
	hash, rng, err := parseGSIKeySchema(ksIn)
	if err != nil {
		return nil, err
	}
	for _, list := range [][]types.KeyAttr{hash, rng} {
		for i, a := range list {
			k, ok := kinds[a.Name]
			if !ok {
				return nil, validation("Attribute " + a.Name + " is not defined in AttributeDefinitions")
			}
			list[i].Kind = k
		}
	}
	proj, err := parseProjection(projIn)
	if err != nil {
		return nil, err
	}
	ix := &Index{Name: *name, Global: true, Projection: proj, Status: StatusActive}
	ix.KeySchema = types.KeySchema{PartitionKey: hash[0].Name, PartitionKind: hash[0].Kind}
	if len(rng) > 0 {
		ix.KeySchema.SortKey, ix.KeySchema.SortKind = rng[0].Name, rng[0].Kind
	}
	if len(hash) > 1 || len(rng) > 1 {
		ix.Multi = &MultiKey{Hash: hash, Range: rng}
	}
	return ix, nil
}

// parseGSIKeySchema checks the KeySchema of a global secondary index, which
// may hold up to MaxGSIHashKeys HASH then MaxGSIRangeKeys RANGE attributes,
// in DynamoDB Local's order (testdata/oracle_mgsi_create.json): the length;
// for each element in turn its name, name length, key type and a name
// already used; no HASH element; a HASH element after another kind or a
// first element that is not HASH; too many HASH, then RANGE elements. It
// returns the attributes with their kinds unset.
func parseGSIKeySchema(ks []api.KeySchemaElement) (hash, rng []types.KeyAttr, err error) {
	if len(ks) == 0 {
		return nil, nil, validation(MsgNoKeySchema)
	}
	if len(ks) > MaxGSIHashKeys+MaxGSIRangeKeys {
		return nil, nil, validation(MsgKeySchemaTooBig)
	}
	seen := map[string]bool{}
	for _, e := range ks {
		if e.AttributeName == nil {
			return nil, nil, validation(MsgAttrNameMissing)
		}
		// An empty name is not refused here: it is then not defined in
		// AttributeDefinitions (DynamoDB Local).
		if len(*e.AttributeName) > 255 {
			return nil, nil, validation(MsgKeyNameLength)
		}
		if e.KeyType == nil {
			return nil, nil, validation(MsgKeyTypeMissing)
		}
		if seen[*e.AttributeName] {
			return nil, nil, validation(MsgSameKeyName)
		}
		seen[*e.AttributeName] = true
	}
	for _, e := range ks {
		// DynamoDB Local accepts and stores any other key type in a
		// multi-attribute key; the real service validates the enum (wording
		// not verified).
		if kt := string(*e.KeyType); kt != "HASH" && kt != "RANGE" {
			return nil, nil, enumErr(kt, "keyType", "HASH, RANGE")
		}
	}
	hashes, order := 0, true
	for i, e := range ks {
		if *e.KeyType == "HASH" {
			hashes++
			if i > 0 && *ks[i-1].KeyType != "HASH" {
				order = false
			}
		}
	}
	switch {
	case hashes == 0:
		return nil, nil, validation(MsgNoHashKey)
	case !order || *ks[0].KeyType != "HASH":
		return nil, nil, validation(MsgKeyOrder)
	case hashes > MaxGSIHashKeys:
		return nil, nil, validation(MsgTooManyGSIHashKeys)
	case len(ks)-hashes > MaxGSIRangeKeys:
		return nil, nil, validation(MsgTooManyGSIRangeKeys)
	}
	for i, e := range ks {
		a := types.KeyAttr{Name: *e.AttributeName}
		if i < hashes {
			hash = append(hash, a)
		} else {
			rng = append(rng, a)
		}
	}
	return hash, rng, nil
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

// Tag limits (real DynamoDB; DynamoDB Local does not support tagging).
const (
	MaxTags        = 50
	MaxTagKeyLen   = 128
	MaxTagValueLen = 256
)

func parseTags(in []api.Tag) ([]Tag, error) {
	if in == nil {
		return nil, nil
	}
	out := make([]Tag, 0, len(in))
	for _, t := range in {
		if t.Key == nil || *t.Key == "" || len(*t.Key) > MaxTagKeyLen {
			return nil, validation("One or more parameter values were invalid: Tag keys must be between 1 and 128 characters long")
		}
		if strings.HasPrefix(*t.Key, "aws:") {
			return nil, validation("One or more parameter values were invalid: Tag key cannot start with \"aws:\"")
		}
		v := str(t.Value)
		if len(v) > MaxTagValueLen {
			return nil, validation("One or more parameter values were invalid: Tag values must be no more than 256 characters long")
		}
		out = append(out, Tag{Key: *t.Key, Value: v})
	}
	return out, nil
}
