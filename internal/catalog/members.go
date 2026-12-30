package catalog

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// The first checks of CreateTable and UpdateTable: each member on its own,
// against the service's API model. Its faults are reported together. The
// enum sets are listed in the service's order (ExtendDB suite,
// tests/test_table_enum_members.py).

// invalidParam starts most sentences of the control plane.
const invalidParam = "One or more parameter values were invalid: "

func invalid(msg string) error { return validation(invalidParam + msg) }

// MsgTableClass refuses an unknown TableClass, before every other member.
const MsgTableClass = "Invalid table-class parameter provided. Please try again with a valid table-class value: [STANDARD, STANDARD_INFREQUENT_ACCESS]."

func checkTableClass(c *api.TableClass) error {
	if c != nil && *c != api.TableClassStandard && *c != api.TableClassStandardInfrequentAccess {
		return validation(MsgTableClass)
	}
	return nil
}

// members collects the constraint faults of a request.
type members struct{ protocol.Constraints }

func enumMember[E ~string](m *members, v *E, member string, set ...string) {
	if v == nil {
		return
	}
	for _, s := range set {
		if string(*v) == s {
			return
		}
	}
	m.Value(string(*v), member, protocol.Enum(set...))
}

func (m *members) billing(mode, throughputMode *api.BillingMode) {
	enumMember(m, mode, "billingMode", BillingProvisioned, BillingPayPerRequest)
	enumMember(m, throughputMode, "tableThroughputMode", BillingProvisioned, BillingPayPerRequest)
}

// indexName checks the name of an index, whose length the service counts in
// characters.
func (m *members) indexName(name *string, member string) {
	if name == nil {
		m.Null(member)
		return
	}
	addNameFaults(&m.Constraints, *name, utf8.RuneCountInString(*name), member)
}

// attributeName checks a name of 1 to 255 characters.
func (m *members) attributeName(name *string, member string) {
	if name == nil {
		m.Null(member)
		return
	}
	switch n := utf8.RuneCountInString(*name); {
	case n < 1:
		m.Value(*name, member, protocol.MinLength(1))
	case n > 255:
		m.Value(*name, member, protocol.MaxLength(255))
	}
}

func (m *members) keySchema(ks []api.KeySchemaElement, member string) {
	if ks == nil {
		m.Null(member)
		return
	}
	for i, e := range ks {
		p := fmt.Sprintf("%s.%d.member.", member, i+1)
		m.attributeName(e.AttributeName, p+"attributeName")
		if e.KeyType == nil {
			m.Null(p + "keyType")
		}
		enumMember(m, e.KeyType, p+"keyType", "HASH", "RANGE")
	}
	if len(ks) == 0 {
		m.Value("[]", member, protocol.MinLength(1))
	}
}

// projection leaves out a missing ProjectionType, which has its own sentence.
func (m *members) projection(p *api.Projection, member string) {
	if p == nil {
		m.Null(member)
		return
	}
	enumMember(m, p.ProjectionType, member+".projectionType", ProjectAll, ProjectInclude, ProjectKeysOnly)
	for _, a := range p.NonKeyAttributes {
		if n := utf8.RuneCountInString(a); n < 1 || n > 255 {
			m.Value("["+strings.Join(p.NonKeyAttributes, ", ")+"]", member+".nonKeyAttributes",
				"Member must satisfy constraint: ["+protocol.MaxLength(255)+", "+protocol.MinLength(1)+"]")
			return
		}
	}
}

func (m *members) throughput(pt *api.ProvisionedThroughput, member string) {
	if pt == nil {
		return
	}
	for _, u := range []struct {
		name string
		v    *int64
	}{{".readCapacityUnits", pt.ReadCapacityUnits}, {".writeCapacityUnits", pt.WriteCapacityUnits}} {
		switch {
		case u.v == nil:
			m.Null(member + u.name)
		case *u.v < 1:
			m.Value(strconv.FormatInt(*u.v, 10), member+u.name, protocol.AtLeast(1))
		}
	}
}

func (m *members) definitions(defs []api.AttributeDefinition, required bool) {
	if defs == nil && required {
		m.Null("attributeDefinitions")
	}
	for i, d := range defs {
		p := fmt.Sprintf("attributeDefinitions.%d.member.", i+1)
		m.attributeName(d.AttributeName, p+"attributeName")
		if d.AttributeType == nil {
			m.Null(p + "attributeType")
		}
		enumMember(m, d.AttributeType, p+"attributeType", "B", "N", "S")
	}
}

func (m *members) stream(s *api.StreamSpecification) {
	if s == nil {
		return
	}
	if s.StreamEnabled == nil {
		m.Null("streamSpecification.streamEnabled")
	}
	enumMember(m, s.StreamViewType, "streamSpecification.streamViewType", "OLD_IMAGE", "KEYS_ONLY", "NEW_AND_OLD_IMAGES", "NEW_IMAGE")
}

func (m *members) sse(s *api.SSESpecification, member string) {
	if s == nil {
		return
	}
	if s.KMSMasterKeyId != nil {
		switch n := utf8.RuneCountInString(*s.KMSMasterKeyId); {
		case n < 1:
			m.Value(*s.KMSMasterKeyId, member+".kMSMasterKeyId", protocol.MinLength(1))
		case n > 2048:
			m.Value(*s.KMSMasterKeyId, member+".kMSMasterKeyId", protocol.MaxLength(2048))
		}
	}
	enumMember(m, s.SSEType, member+".sSEType", "AES256", "KMS")
}

// vector checks a vector index (or its creation) before it is refused:
// dynafdb has no vector index.
func (m *members) vector(name *string, dimensions *int64, distance *api.VectorDistanceFunction, attr *api.VectorAttributeDefinition, proj *api.Projection, member string) {
	m.indexName(name, member+".indexName")
	switch {
	case dimensions == nil:
		m.Null(member + ".dimensions")
	case *dimensions < 1:
		m.Value(strconv.FormatInt(*dimensions, 10), member+".dimensions", protocol.AtLeast(1))
	}
	if distance == nil {
		m.Null(member + ".distanceFunction")
	}
	enumMember(m, distance, member+".distanceFunction", "COSINE", "DOT_PRODUCT", "EUCLIDEAN") // order not verified
	m.projection(proj, member+".projection")
	if attr == nil {
		m.Null(member + ".vectorAttribute")
	} else {
		m.attributeName(attr.AttributeName, member+".vectorAttribute.attributeName")
	}
}

func createMembers(in *api.CreateTableInput) error {
	var m members
	m.billing(in.BillingMode, in.TableThroughputMode)
	for i, g := range in.GlobalSecondaryIndexes {
		p := fmt.Sprintf("globalSecondaryIndexes.%d.member.", i+1)
		m.indexName(g.IndexName, p+"indexName")
		m.keySchema(g.KeySchema, p+"keySchema")
		m.projection(g.Projection, p+"projection")
		m.throughput(g.ProvisionedThroughput, p+"provisionedThroughput")
	}
	for i, v := range in.VectorIndexes {
		m.vector(v.IndexName, v.Dimensions, v.DistanceFunction, v.VectorAttribute, v.Projection, fmt.Sprintf("vectorIndexes.%d.member", i+1))
	}
	m.keySchema(in.KeySchema, "keySchema")
	m.sse(in.SSESpecification, "sSESpecification")
	m.throughput(in.ProvisionedThroughput, "provisionedThroughput")
	m.stream(in.StreamSpecification)
	m.definitions(in.AttributeDefinitions, true)
	for i, l := range in.LocalSecondaryIndexes {
		p := fmt.Sprintf("localSecondaryIndexes.%d.member.", i+1)
		m.indexName(l.IndexName, p+"indexName")
		m.keySchema(l.KeySchema, p+"keySchema")
		m.projection(l.Projection, p+"projection")
	}
	return m.Err()
}

func updateMembers(in *api.UpdateTableInput) error {
	var m members
	m.billing(in.BillingMode, in.TableThroughputMode)
	for i, u := range in.GlobalSecondaryIndexUpdates {
		p := fmt.Sprintf("globalSecondaryIndexUpdates.%d.member.", i+1)
		if c := u.Create; c != nil {
			m.indexName(c.IndexName, p+"create.indexName")
			m.keySchema(c.KeySchema, p+"create.keySchema")
			m.projection(c.Projection, p+"create.projection")
			m.throughput(c.ProvisionedThroughput, p+"create.provisionedThroughput")
		}
		if u.Update != nil {
			m.indexName(u.Update.IndexName, p+"update.indexName")
			m.throughput(u.Update.ProvisionedThroughput, p+"update.provisionedThroughput")
		}
		if u.Delete != nil {
			m.indexName(u.Delete.IndexName, p+"delete.indexName")
		}
	}
	for i, u := range in.VectorIndexUpdates {
		p := fmt.Sprintf("vectorIndexUpdates.%d.member.", i+1)
		if c := u.Create; c != nil {
			m.vector(c.IndexName, c.Dimensions, c.DistanceFunction, c.VectorAttribute, c.Projection, p+"create")
		}
		if u.Delete != nil {
			m.indexName(u.Delete.IndexName, p+"delete.indexName")
		}
	}
	m.sse(in.SSESpecification, "sSESpecification")
	m.throughput(in.ProvisionedThroughput, "provisionedThroughput")
	m.stream(in.StreamSpecification)
	m.definitions(in.AttributeDefinitions, false)
	return m.Err()
}

// What dynafdb refuses instead of dropping it. These come after every check
// of the service: a malformed request gets the service's answer.
const (
	MsgNoResourcePolicy = invalidParam + "ResourcePolicy is not supported by dynafdb"
	MsgNoVectorIndex    = invalidParam + "Vector indexes are not supported by dynafdb"
	MsgNoKMSKey         = invalidParam + "KMSMasterKeyId is not supported by dynafdb: a table cannot use a KMS key of its own"
)

// CheckSSE checks an SSESpecification given at member, KMS keys excepted:
// dynafdb has none (checkKMSKey).
func CheckSSE(s *api.SSESpecification, member string) error {
	var m members
	m.sse(s, member)
	if err := m.Err(); err != nil {
		return err
	}
	return checkSSE(s)
}

func checkSSE(s *api.SSESpecification) error {
	if s == nil {
		return nil
	}
	on, key := s.Enabled != nil && *s.Enabled, s.KMSMasterKeyId != nil
	switch {
	case !on && key:
		return invalid("KMSMasterKeyId can not be specified if Enabled is false")
	case !on && s.SSEType != nil:
		return invalid("SSEType can not be specified if Enabled is false")
	case key && s.SSEType == nil:
		return invalid("SSEType KMS is required if KMSMasterKeyId is specified")
	case key && *s.SSEType == api.SSETypeAes256:
		return invalid("KMSMasterKeyId is only supported for KMS encryption type")
	case s.SSEType != nil && *s.SSEType == api.SSETypeAes256:
		return invalid("SSEType AES256 is not supported")
	}
	return nil
}

// CheckKMSKey refuses a specification that names a KMS key.
func CheckKMSKey(s *api.SSESpecification) error {
	if s != nil && s.KMSMasterKeyId != nil {
		return validation(MsgNoKMSKey)
	}
	return nil
}

// sseType is what a checked specification stores in Table.SSE.
func sseType(s *api.SSESpecification) string {
	if s == nil || s.Enabled == nil || !*s.Enabled {
		return ""
	}
	return string(api.SSETypeKms)
}
