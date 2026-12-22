package streams

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// ExtName is the key of the streams state in catalog.Table.Ext.
const ExtName = "streams"

// Stream statuses (DescribeStream StreamStatus).
const (
	StatusEnabled  = "ENABLED"
	StatusDisabled = "DISABLED"
)

// State is the per-table stream state kept in Table.Ext["streams"]. It
// changes only with the descriptor (catalog transactions), so every item
// write reads it for free with the descriptor and conflicts with a
// generation change.
type State struct {
	// NextGen numbers the generations of the table (every stream of the
	// table shares the counter: gen is in the record keys, not the label).
	NextGen uint64 `json:"nextGen"`
	// Streams, oldest first. Only the last one may be enabled.
	Streams []*Stream `json:"streams,omitempty"`
	// Records is the key prefix of the table's stream records: a
	// directory of the cell's "stream-records" directory, named by the
	// table ID (RecordsOf), outside the table's key space, so that the
	// records outlive DeleteTable (records.go). nil for a state created
	// before it existed: the records are then in the table's prefix.
	Records   []byte `json:"records,omitempty"`
	RecordsOf string `json:"recordsOf,omitempty"`
}

// recPrefix returns the prefix the record keys of t start with
// (keys.StreamKey's tablePrefix).
func (st *State) recPrefix(t *catalog.Table) []byte {
	if st.Records != nil && st.RecordsOf == t.ID {
		return st.Records
	}
	return t.Prefix
}

// Stream is one stream of the table (one StreamArn, one label).
type Stream struct {
	Label    string    `json:"label"`
	ViewType string    `json:"viewType"`
	Created  time.Time `json:"created"`
	// Disabled is the time the stream was disabled (zero while enabled).
	Disabled time.Time `json:"disabled,omitzero"`
	// Gens, oldest first; the last one is open while the stream is enabled.
	Gens []*Gen `json:"gens"`
}

// Gen is a generation of shards: Shards shards, record shard
// Hash32(pk) % Shards. A generation replacing another one doubles the
// shard count, so shard j of a child generation has exactly one parent,
// shard j % parent.Shards of the parent generation.
type Gen struct {
	Num    uint64 `json:"num"`
	Shards int    `json:"shards"`
	// CreatedMs is the creation time in Unix milliseconds (ShardId); it
	// grows strictly from one generation of the table to the next, so that
	// ShardIds sort in generation order.
	CreatedMs int64 `json:"createdMs"`
	// Parent is the generation this one replaces (0: none).
	Parent uint64 `json:"parent,omitempty"`
	// Closed is set when the generation stops receiving records (stream
	// disabled or generation replaced).
	Closed   bool      `json:"closed,omitempty"`
	ClosedAt time.Time `json:"closedAt,omitzero"`
	// SeqOffset is added to the commit version of the versionstamps of the
	// generation's records and boundaries to make their sequence numbers
	// (0 but for a generation opened by a move to another cell, whose
	// cluster's versions may be lower than the source's: migrate.go, and
	// for its descendants: a split child inherits its parent's offset).
	SeqOffset uint64 `json:"seqOffset,omitempty"`
}

// expose returns the versionstamp a sequence number shows for vs, stored
// in generation g.
func (g *Gen) expose(vs keys.Versionstamp) keys.Versionstamp {
	if g == nil || g.SeqOffset == 0 {
		return vs
	}
	binary.BigEndian.PutUint64(vs[:8], binary.BigEndian.Uint64(vs[:8])+g.SeqOffset)
	return vs
}

// stored is the inverse of expose: the stored versionstamp of a sequence
// number of generation g (false when it is below the offset).
func (g *Gen) stored(vs keys.Versionstamp) (keys.Versionstamp, bool) {
	if g == nil || g.SeqOffset == 0 {
		return vs, true
	}
	v := binary.BigEndian.Uint64(vs[:8])
	if v < g.SeqOffset {
		return vs, false
	}
	binary.BigEndian.PutUint64(vs[:8], v-g.SeqOffset)
	return vs, true
}

// Enabled reports whether the stream receives records.
func (s *Stream) Enabled() bool { return s.Disabled.IsZero() }

// Status is the DescribeStream StreamStatus.
func (s *Stream) Status() string {
	if s.Enabled() {
		return StatusEnabled
	}
	return StatusDisabled
}

// Gen returns the generation num of the stream, or nil.
func (s *Stream) Gen(num uint64) *Gen {
	for _, g := range s.Gens {
		if g.Num == num {
			return g
		}
	}
	return nil
}

// Open returns the generation receiving records, or nil.
func (s *Stream) Open() *Gen {
	if !s.Enabled() || len(s.Gens) == 0 {
		return nil
	}
	if g := s.Gens[len(s.Gens)-1]; !g.Closed {
		return g
	}
	return nil
}

// Stream returns the stream with the given label, or nil.
func (st *State) Stream(label string) *Stream {
	for _, s := range st.Streams {
		if s.Label == label {
			return s
		}
	}
	return nil
}

// Current returns the enabled stream, or nil.
func (st *State) Current() *Stream {
	if len(st.Streams) == 0 {
		return nil
	}
	if s := st.Streams[len(st.Streams)-1]; s.Enabled() {
		return s
	}
	return nil
}

// Gen returns the generation num of any stream of the table.
func (st *State) Gen(num uint64) (*Stream, *Gen) {
	for _, s := range st.Streams {
		if g := s.Gen(num); g != nil {
			return s, g
		}
	}
	return nil, nil
}

// lastCreatedMs is the largest generation creation time of the table.
func (st *State) lastCreatedMs() int64 {
	var m int64
	for _, s := range st.Streams {
		for _, g := range s.Gens {
			m = max(m, g.CreatedMs)
		}
	}
	return m
}

// ReadState decodes the stream state of a table (a zero State when absent).
func ReadState(t *catalog.Table) (*State, error) {
	st := &State{}
	if _, err := t.GetExt(ExtName, st); err != nil {
		return nil, fmt.Errorf("streams: state of %q: %w", t.Name, err)
	}
	if st.NextGen == 0 {
		st.NextGen = 1
	}
	return st, nil
}

// stateCache keeps decoded states by table ID and descriptor version, so
// the write path decodes the JSON once per descriptor change.
type stateCache struct {
	mu sync.Mutex
	m  map[string]cachedState
}

type cachedState struct {
	version int64
	st      *State
}

// get returns the decoded state of t; it must not be modified.
func (c *stateCache) get(t *catalog.Table) (*State, error) {
	c.mu.Lock()
	if e, ok := c.m[t.ID]; ok && e.version == t.Version {
		c.mu.Unlock()
		return e.st, nil
	}
	c.mu.Unlock()
	st, err := ReadState(t)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.m == nil || len(c.m) > 10000 {
		c.m = map[string]cachedState{}
	}
	c.m[t.ID] = cachedState{t.Version, st}
	c.mu.Unlock()
	return st, nil
}

// ShardID formats the ShardId of shard i of generation g as DynamoDB does,
// "shardId-<20-digit creation ms>-<8 hex digits>". The hex part holds the
// generation (16 bits) and the shard index (16 bits), so ShardIds sort in
// (generation, shard) order.
func ShardID(g *Gen, i int) string {
	return fmt.Sprintf("shardId-%020d-%04x%04x", g.CreatedMs, uint16(g.Num), uint16(i))
}

// ParseShardID returns the creation time, generation (low 16 bits) and
// shard of a ShardId produced by ShardID.
func ParseShardID(id string) (createdMs int64, gen16 uint16, shard int, ok bool) {
	if len(id) != 8+20+1+8 || !strings.HasPrefix(id, "shardId-") || id[28] != '-' {
		return 0, 0, 0, false
	}
	ms, err := strconv.ParseInt(id[8:28], 10, 64)
	if err != nil || ms < 0 {
		return 0, 0, 0, false
	}
	h, err := strconv.ParseUint(id[29:], 16, 32)
	if err != nil || id[29:] != strings.ToLower(id[29:]) {
		return 0, 0, 0, false
	}
	return ms, uint16(h >> 16), int(h & 0xFFFF), true
}

// FindShard returns the generation and shard index of a ShardId in st.
func (s *Stream) FindShard(id string) (*Gen, int, bool) {
	ms, g16, i, ok := ParseShardID(id)
	if !ok {
		return nil, 0, false
	}
	for _, g := range s.Gens {
		if g.CreatedMs == ms && uint16(g.Num) == g16 && i < g.Shards {
			return g, i, true
		}
	}
	return nil, 0, false
}

// Sequence numbers. A record's SequenceNumber is its 12-byte versionstamp
// (decision D8) written in decimal with SeqDigits digits, zero padded:
// string order is numeric order, and the length is within the 21 to 40
// characters DynamoDB accepts.
const SeqDigits = 29

var maxVS = new(big.Int).Lsh(big.NewInt(1), 96)

// FormatSeq writes a versionstamp as a sequence number.
func FormatSeq(vs keys.Versionstamp) string {
	n := new(big.Int).SetBytes(vs[:])
	s := n.String()
	if len(s) < SeqDigits {
		s = strings.Repeat("0", SeqDigits-len(s)) + s
	}
	return s
}

// ParseSeq reads a sequence number: decimal digits with any number of
// leading zeros and at most one leading '+'. A digit may be any Unicode
// decimal digit (category Nd) below U+10000, as Amazon DynamoDB accepts
// (Arabic-Indic, Devanagari, fullwidth; measured by the ExtendDB suite,
// tests/test_streams_sequence_number_form.py, not verified; DynamoDB Local
// accepts '+'); superscripts, circled digits and digits outside the Basic
// Multilingual Plane are refused.
func ParseSeq(s string) (keys.Versionstamp, bool) {
	var vs keys.Versionstamp
	s = strings.TrimPrefix(s, "+")
	if s == "" {
		return vs, false
	}
	ascii := make([]byte, 0, len(s))
	for _, r := range s {
		d, ok := digitValue(r)
		if !ok {
			return vs, false
		}
		ascii = append(ascii, '0'+d)
	}
	n, ok := new(big.Int).SetString(string(ascii), 10)
	if !ok || n.Cmp(maxVS) >= 0 {
		return vs, false
	}
	n.FillBytes(vs[:])
	return vs, true
}

// digitValue is the value of a decimal digit of the Basic Multilingual
// Plane. Unicode puts every Nd digit in a run of whole sets of ten starting
// at a zero, so the value is the distance to the start of the run, modulo
// ten.
func digitValue(r rune) (byte, bool) {
	if r >= '0' && r <= '9' {
		return byte(r - '0'), true
	}
	if r >= 0x10000 || !unicode.IsDigit(r) {
		return 0, false
	}
	first := r
	for first > 0 && unicode.IsDigit(first-1) {
		first--
	}
	return byte((r - first) % 10), true
}

// seqLen is the length of a SequenceNumber as DynamoDB counts it:
// characters, not bytes nor UTF-16 code units (21 digits of U+1D7CE get
// the form refusal, not the length one: ExtendDB suite,
// tests/test_streams_sequence_number_form.py).
func seqLen(s string) int { return utf8.RuneCountInString(s) }

// clone returns a deep copy of st (descriptor states are shared).
func (st *State) clone() *State {
	b, err := json.Marshal(st)
	if err != nil {
		panic(err)
	}
	var c State
	if err := json.Unmarshal(b, &c); err != nil {
		panic(err)
	}
	return &c
}
