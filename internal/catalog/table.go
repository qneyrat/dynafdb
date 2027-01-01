package catalog

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/types"
)

// DescriptorFormat is the version of the persisted Table JSON.
const DescriptorFormat = 1

// Table and index statuses (api.TableStatus / api.IndexStatus values).
const (
	StatusCreating = "CREATING"
	StatusUpdating = "UPDATING"
	StatusDeleting = "DELETING"
	StatusActive   = "ACTIVE"
)

// Projection types.
const (
	ProjectAll      = "ALL"
	ProjectKeysOnly = "KEYS_ONLY"
	ProjectInclude  = "INCLUDE"
)

// Billing modes.
const (
	BillingProvisioned   = "PROVISIONED"
	BillingPayPerRequest = "PAY_PER_REQUEST"
)

// Table is the persisted descriptor of a table. It is immutable once
// returned by the catalog (cached and shared between requests): copy it
// with Clone before changing it.
//
// Other packages that need per-table state not modelled here store it
// under Ext[<their package name>] (JSON), changed through Catalog.Mutate.
type Table struct {
	Format int    `json:"format"`
	Name   string `json:"name"`
	// ID is the internal identifier (a UUID, also returned as TableId);
	// a table deleted then recreated under the same name gets a new one.
	ID string `json:"id"`
	// Prefix is the raw key prefix of the table, allocated by the directory
	// layer under the cell's "tables" directory. Every key of the table
	// (items, indexes, streams, TTL, markers) starts with it (package keys).
	Prefix []byte `json:"prefix"`
	// Version increases by one on every change of the descriptor.
	Version   int64     `json:"version"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"createdAt"`

	AttributeDefinitions []AttributeDefinition `json:"attributeDefinitions"`
	KeySchema            types.KeySchema       `json:"keySchema"`
	LSIs                 []*Index              `json:"lsis,omitempty"`
	GSIs                 []*Index              `json:"gsis,omitempty"`
	// NextIndexNum numbers indexes (Index.Num) without reuse.
	NextIndexNum uint64 `json:"nextIndexNum"`

	Billing            Billing   `json:"billing"`
	OnDemand           *OnDemand `json:"onDemand,omitempty"`
	Stream             Stream    `json:"stream"`
	TTL                TTL       `json:"ttl"`
	Tags               []Tag     `json:"tags,omitempty"`
	DeletionProtection bool      `json:"deletionProtection"`
	TableClass         string    `json:"tableClass,omitempty"`
	// Warm is the highest warm throughput asked for or reached; use
	// WarmThroughput, which has the floor of the billing mode too.
	Warm *Warm `json:"warm,omitempty"`
	// SSE is "KMS" for a table created or updated with SSESpecification
	// Enabled. It is only reported (SSEDescription): nothing more is
	// encrypted (doc.go).
	SSE string `json:"sse,omitempty"`
	// ClassChanges are the dates of the table class changes of the last 30
	// days (updateClass).
	ClassChanges []time.Time                `json:"classChanges,omitempty"`
	Ext          map[string]json.RawMessage `json:"ext,omitempty"`
}

// AttributeDefinition is one entry of AttributeDefinitions.
type AttributeDefinition struct {
	Name string `json:"name"`
	Type string `json:"type"` // S, N or B
}

// Index is a local or global secondary index.
type Index struct {
	Name string `json:"name"`
	// Num identifies the index in keys (keys.LSIKey, keys.GSIKey); unique
	// within the table and never reused.
	Num       uint64          `json:"num"`
	Global    bool            `json:"global"`
	KeySchema types.KeySchema `json:"keySchema"`
	// Multi is the key of a GSI with several HASH or several RANGE
	// attributes (multi-attribute keys, up to 4 + 4); KeySchema then holds
	// its first HASH and first RANGE attribute only. nil for every other
	// index: use HashAttrs, RangeAttrs and KeyNames, which cover both.
	Multi      *MultiKey  `json:"multiKey,omitempty"`
	Projection Projection `json:"projection"`
	// Status is ACTIVE, CREATING (online creation: written by every write,
	// not readable, backfill running), or DELETING.
	Status      string    `json:"status"`
	Backfilling bool      `json:"backfilling,omitempty"`
	Read        int64     `json:"read,omitempty"`  // GSI provisioned RCU
	Write       int64     `json:"write,omitempty"` // GSI provisioned WCU
	OnDemand    *OnDemand `json:"onDemand,omitempty"`
	Warm        *Warm     `json:"warm,omitempty"` // see IndexWarmThroughput
	CreatedAt   time.Time `json:"createdAt"`
}

// MultiKey lists the key attributes of a GSI with a multi-attribute key, in
// key schema order.
type MultiKey struct {
	Hash  []types.KeyAttr `json:"hash"`
	Range []types.KeyAttr `json:"range,omitempty"`
}

// IsMulti reports whether ix has a multi-attribute key (more than one HASH
// or more than one RANGE attribute).
func (ix *Index) IsMulti() bool { return ix.Multi != nil }

// HashAttrs returns the HASH attributes of the index key, in key schema
// order (one, except for a multi-attribute GSI key).
func (ix *Index) HashAttrs() []types.KeyAttr {
	if ix.Multi != nil {
		return ix.Multi.Hash
	}
	return []types.KeyAttr{{Name: ix.KeySchema.PartitionKey, Kind: ix.KeySchema.PartitionKind}}
}

// RangeAttrs returns the RANGE attributes of the index key, in key schema
// order (none or one, except for a multi-attribute GSI key).
func (ix *Index) RangeAttrs() []types.KeyAttr {
	if ix.Multi != nil {
		return ix.Multi.Range
	}
	if !ix.KeySchema.HasSortKey() {
		return nil
	}
	return []types.KeyAttr{{Name: ix.KeySchema.SortKey, Kind: ix.KeySchema.SortKind}}
}

// KeyNames returns the names of the index key attributes: the HASH ones,
// then the RANGE ones.
func (ix *Index) KeyNames() []string {
	var out []string
	for _, a := range ix.HashAttrs() {
		out = append(out, a.Name)
	}
	for _, a := range ix.RangeAttrs() {
		out = append(out, a.Name)
	}
	return out
}

// IsKeyAttr reports whether name is one of the index key attributes.
func (ix *Index) IsKeyAttr(name string) bool {
	for _, n := range ix.KeyNames() {
		if n == name {
			return true
		}
	}
	return false
}

// Projection of an index.
type Projection struct {
	Type   string   `json:"type"` // ALL, KEYS_ONLY, INCLUDE
	NonKey []string `json:"nonKey,omitempty"`
}

// Billing holds the capacity mode and provisioned throughput.
type Billing struct {
	Mode                      string    `json:"mode"`
	Read                      int64     `json:"read"`
	Write                     int64     `json:"write"`
	LastUpdateToPayPerRequest time.Time `json:"lastUpdateToPayPerRequest,omitzero"`
	LastIncrease              time.Time `json:"lastIncrease,omitzero"`
	LastDecrease              time.Time `json:"lastDecrease,omitzero"`
	DecreasesToday            int64     `json:"decreasesToday,omitempty"`
}

// OnDemand is OnDemandThroughput.
type OnDemand struct {
	MaxRead  int64 `json:"maxRead,omitempty"`
	MaxWrite int64 `json:"maxWrite,omitempty"`
}

// Stream is the stream state. Label is the label of the latest stream
// (LatestStreamLabel); it is kept when the stream is disabled, as DynamoDB
// keeps LatestStreamArn. The streams package owns the shard layout and may
// keep more state in Ext["streams"].
type Stream struct {
	Enabled  bool   `json:"enabled"`
	ViewType string `json:"viewType,omitempty"`
	Label    string `json:"label,omitempty"`
}

// TTL is the time to live configuration (UpdateTimeToLive).
type TTL struct {
	AttributeName string `json:"attributeName,omitempty"`
	Enabled       bool   `json:"enabled"`
}

// Tag is one resource tag.
type Tag struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Clone returns a deep copy of t.
func (t *Table) Clone() *Table {
	b, err := json.Marshal(t)
	if err != nil {
		panic(fmt.Sprintf("catalog: clone: %v", err))
	}
	var c Table
	if err := json.Unmarshal(b, &c); err != nil {
		panic(fmt.Sprintf("catalog: clone: %v", err))
	}
	return &c
}

// Active reports whether the table accepts data plane requests.
func (t *Table) Active() bool { return t.Status == StatusActive || t.Status == StatusUpdating }

// Index returns the secondary index named name (LSI or GSI), or nil.
func (t *Table) Index(name string) *Index {
	for _, ix := range t.LSIs {
		if ix.Name == name {
			return ix
		}
	}
	for _, ix := range t.GSIs {
		if ix.Name == name {
			return ix
		}
	}
	return nil
}

// Indexes returns the LSIs then the GSIs.
func (t *Table) Indexes() []*Index {
	out := make([]*Index, 0, len(t.LSIs)+len(t.GSIs))
	out = append(out, t.LSIs...)
	return append(out, t.GSIs...)
}

// AttributeType returns the declared type of an attribute ("S", "N", "B")
// or "".
func (t *Table) AttributeType(name string) string {
	for _, a := range t.AttributeDefinitions {
		if a.Name == name {
			return a.Type
		}
	}
	return ""
}

// Projects reports whether the index stores attribute name (key
// attributes of the table and of the index are always projected).
func (ix *Index) Projects(t *Table, name string) bool {
	if ix.Projection.Type == ProjectAll || isKeyAttr(t.KeySchema, name) || ix.IsKeyAttr(name) {
		return true
	}
	if ix.Projection.Type == ProjectInclude {
		for _, a := range ix.Projection.NonKey {
			if a == name {
				return true
			}
		}
	}
	return false
}

func isKeyAttr(ks types.KeySchema, name string) bool {
	return name == ks.PartitionKey || (ks.SortKey != "" && name == ks.SortKey)
}

// GetExt decodes Ext[name] into v; it reports false when absent.
func (t *Table) GetExt(name string, v any) (bool, error) {
	raw, ok := t.Ext[name]
	if !ok {
		return false, nil
	}
	return true, json.Unmarshal(raw, v)
}

// SetExt stores v as Ext[name] (on a Clone, inside Catalog.Mutate).
func (t *Table) SetExt(name string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if t.Ext == nil {
		t.Ext = map[string]json.RawMessage{}
	}
	t.Ext[name] = raw
	return nil
}

// indexKeySchemaAPI renders the key schema of an index (every attribute of
// a multi-attribute key) as KeySchemaElements.
func indexKeySchemaAPI(ix *Index) []api.KeySchemaElement {
	if ix.Multi == nil {
		return keySchemaAPI(ix.KeySchema)
	}
	var out []api.KeySchemaElement
	for _, a := range ix.Multi.Hash {
		out = append(out, api.KeySchemaElement{AttributeName: api.Ptr(a.Name), KeyType: api.Ptr(api.KeyType("HASH"))})
	}
	for _, a := range ix.Multi.Range {
		out = append(out, api.KeySchemaElement{AttributeName: api.Ptr(a.Name), KeyType: api.Ptr(api.KeyType("RANGE"))})
	}
	return out
}

// keySchemaAPI renders a types.KeySchema as KeySchemaElements.
func keySchemaAPI(ks types.KeySchema) []api.KeySchemaElement {
	out := []api.KeySchemaElement{{AttributeName: api.Ptr(ks.PartitionKey), KeyType: api.Ptr(api.KeyType("HASH"))}}
	if ks.HasSortKey() {
		out = append(out, api.KeySchemaElement{AttributeName: api.Ptr(ks.SortKey), KeyType: api.Ptr(api.KeyType("RANGE"))})
	}
	return out
}
