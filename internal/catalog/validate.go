package catalog

import (
	"strings"

	"github.com/qneyrat/dynafdb/internal/api"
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

// ValidTableName reports whether s is a valid table or index name: 3 to 255
// characters among a-z, A-Z, 0-9, '_', '-' and '.'.
func ValidTableName(s string) bool {
	if len(s) < 3 || len(s) > 255 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.') {
			return false
		}
	}
	return true
}

// CheckTableName validates a TableName member (nil means absent).
func CheckTableName(name *string) error {
	if name == nil || !ValidTableName(*name) {
		return validation(MsgInvalidName)
	}
	return nil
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
			used[ix.KeySchema.PartitionKey] = true
			if ix.KeySchema.HasSortKey() {
				used[ix.KeySchema.SortKey] = true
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
	iks, err := parseKeySchema(ksIn)
	if err != nil {
		return nil, err
	}
	var ok bool
	if iks.PartitionKind, ok = kinds[iks.PartitionKey]; !ok {
		return nil, validation("Attribute " + iks.PartitionKey + " is not defined in AttributeDefinitions")
	}
	if iks.HasSortKey() {
		if iks.SortKind, ok = kinds[iks.SortKey]; !ok {
			return nil, validation("Attribute " + iks.SortKey + " is not defined in AttributeDefinitions")
		}
	}
	proj, err := parseProjection(projIn)
	if err != nil {
		return nil, err
	}
	return &Index{Name: *name, Global: true, KeySchema: iks, Projection: proj, Status: StatusActive}, nil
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
