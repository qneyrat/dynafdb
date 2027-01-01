// Capacity unit arithmetic and per-table/per-index aggregation for
// ReturnConsumedCapacity. Rules in doc.go.

package capacity

// Unit sizes in bytes.
const (
	ReadUnitBytes  = 4096
	WriteUnitBytes = 1024
	// TransactionMultiplier is the cost factor of transactional operations.
	TransactionMultiplier = 2
)

// ReadUnits returns the read capacity units for reading sizeBytes: one unit
// per started 4 KB, at least one, halved when the read is eventually
// consistent.
func ReadUnits(sizeBytes int, consistent bool) float64 {
	u := float64(units(sizeBytes, ReadUnitBytes))
	if !consistent {
		u /= 2
	}
	return u
}

// WriteUnits returns the write capacity units for writing sizeBytes: one unit
// per started 1 KB, at least one.
func WriteUnits(sizeBytes int) float64 {
	return float64(units(sizeBytes, WriteUnitBytes))
}

// ReplaceUnits returns the write units of a write that replaces, updates or
// deletes an existing item: DynamoDB charges the larger of the old and new
// item sizes (oldSize 0 when there was no item, newSize 0 for a delete).
func ReplaceUnits(oldSize, newSize int) float64 {
	return WriteUnits(max(oldSize, newSize))
}

// LSIEntryOverhead is added to the size of a local secondary index entry
// (its projected attributes) before computing its write units. Global
// secondary index entries have none in DynamoDB Local.
const LSIEntryOverhead = 100

// IndexWriteUnits returns the write units charged on one secondary index by
// a write that changes the item's entry in that index. oldEntry and newEntry
// are the entry sizes before and after the write (projected attributes, plus
// LSIEntryOverhead for a local index), 0 when there is no entry. When both
// exist with the same index key the entry is rewritten in place:
// WriteUnits(max(old, new)). When the index key changes, the old entry is
// deleted and the new one written: WriteUnits(old) + WriteUnits(new). The
// caller charges nothing, and does not call it, when the entry is unchanged
// or absent on both sides.
func IndexWriteUnits(oldEntry, newEntry int, sameKey bool) float64 {
	switch {
	case oldEntry > 0 && newEntry > 0 && sameKey:
		return WriteUnits(max(oldEntry, newEntry))
	case oldEntry > 0 && newEntry > 0:
		return WriteUnits(oldEntry) + WriteUnits(newEntry)
	case oldEntry > 0:
		return WriteUnits(oldEntry)
	case newEntry > 0:
		return WriteUnits(newEntry)
	}
	return 0
}

// Transactional returns the cost of units consumed inside a transaction.
func Transactional(units float64) float64 { return units * TransactionMultiplier }

func units(size, per int) int {
	if size <= 0 {
		return 1
	}
	return (size + per - 1) / per
}

// Mode is a ReturnConsumedCapacity value.
type Mode uint8

// ReturnConsumedCapacity modes.
const (
	ModeNone Mode = iota
	ModeTotal
	ModeIndexes
)

// ParseMode parses "NONE", "TOTAL" or "INDEXES"; "" is ModeNone. ok is false
// for any other value (the request layer validates enums).
func ParseMode(s string) (m Mode, ok bool) {
	switch s {
	case "", "NONE":
		return ModeNone, true
	case "TOTAL":
		return ModeTotal, true
	case "INDEXES":
		return ModeIndexes, true
	}
	return ModeNone, false
}

// String returns the DynamoDB spelling of m.
func (m Mode) String() string {
	switch m {
	case ModeTotal:
		return "TOTAL"
	case ModeIndexes:
		return "INDEXES"
	}
	return "NONE"
}

// Consumed accumulates the units consumed on one table and its indexes. The
// zero value is ready to use once TableName is set.
type Consumed struct {
	TableName string
	Table     float64            // units on the base table
	GSI       map[string]float64 // units per global secondary index
	LSI       map[string]float64 // units per local secondary index
}

// AddTable charges units to the base table.
func (c *Consumed) AddTable(units float64) { c.Table += units }

// AddGSI charges units to a global secondary index.
func (c *Consumed) AddGSI(index string, units float64) { c.GSI = add(c.GSI, index, units) }

// AddLSI charges units to a local secondary index.
func (c *Consumed) AddLSI(index string, units float64) { c.LSI = add(c.LSI, index, units) }

func add(m map[string]float64, k string, v float64) map[string]float64 {
	if m == nil {
		m = make(map[string]float64)
	}
	m[k] += v
	return m
}

// Merge adds the units of o (same table) to c.
func (c *Consumed) Merge(o Consumed) {
	c.Table += o.Table
	for k, v := range o.GSI {
		c.AddGSI(k, v)
	}
	for k, v := range o.LSI {
		c.AddLSI(k, v)
	}
}

// ScaleTable multiplies the units of the table by f (a transaction uses
// TransactionMultiplier). Those of the indexes stay: a transaction charges
// them as an UpdateItem (ExtendDB suite, measured on Amazon DynamoDB;
// DynamoDB Local doubles them too).
func (c *Consumed) ScaleTable(f float64) { c.Table *= f }

// Total returns the units of the table and all its indexes.
func (c Consumed) Total() float64 {
	t := c.Table
	for _, v := range c.GSI {
		t += v
	}
	for _, v := range c.LSI {
		t += v
	}
	return t
}

// Units is the Capacity shape: units consumed on a table or an index.
type Units struct {
	CapacityUnits float64 `json:"CapacityUnits"`
}

// Report is the ConsumedCapacity shape of a response, already filtered by
// mode. Its JSON encoding matches DynamoDB's.
type Report struct {
	TableName              string           `json:"TableName"`
	CapacityUnits          float64          `json:"CapacityUnits"`
	Table                  *Units           `json:"Table,omitempty"`
	LocalSecondaryIndexes  map[string]Units `json:"LocalSecondaryIndexes,omitempty"`
	GlobalSecondaryIndexes map[string]Units `json:"GlobalSecondaryIndexes,omitempty"`
}

// Report returns the ConsumedCapacity to send for mode, or nil for ModeNone.
func (c Consumed) Report(mode Mode) *Report {
	if mode == ModeNone {
		return nil
	}
	r := &Report{TableName: c.TableName, CapacityUnits: c.Total()}
	if mode == ModeIndexes {
		r.Table = &Units{c.Table}
		r.GlobalSecondaryIndexes = toUnits(c.GSI)
		r.LocalSecondaryIndexes = toUnits(c.LSI)
	}
	return r
}

func toUnits(m map[string]float64) map[string]Units {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]Units, len(m))
	for k, v := range m {
		out[k] = Units{v}
	}
	return out
}

// Tally accumulates Consumed per table for batch and transaction operations,
// remembering the order in which tables were first charged.
type Tally struct {
	order  []string
	tables map[string]*Consumed
}

// Table returns the accumulator of a table, creating it on first use.
func (t *Tally) Table(name string) *Consumed {
	if c, ok := t.tables[name]; ok {
		return c
	}
	if t.tables == nil {
		t.tables = make(map[string]*Consumed)
	}
	c := &Consumed{TableName: name}
	t.tables[name] = c
	t.order = append(t.order, name)
	return c
}

// Reports returns one Report per table in first-charged order, or nil for
// ModeNone.
func (t *Tally) Reports(mode Mode) []Report {
	if mode == ModeNone {
		return nil
	}
	out := make([]Report, 0, len(t.order))
	for _, name := range t.order {
		out = append(out, *t.tables[name].Report(mode))
	}
	return out
}
