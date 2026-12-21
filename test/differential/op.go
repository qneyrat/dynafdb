package differential

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Op kinds. A plain call sends Body once; the others are composite: each
// side follows its own cursors (LastEvaluatedKey, UnprocessedKeys, shard
// iterators), so an op never depends on the answers of an earlier op.
const (
	KindCall      = "call"      // one request, Target + Body
	KindQueryAll  = "queryAll"  // Query, paginated to the end
	KindScanAll   = "scanAll"   // Scan (every segment), paginated to the end
	KindBatchGet  = "batchGet"  // BatchGetItem until no UnprocessedKeys
	KindStream    = "stream"    // read the table's latest stream from TRIM_HORIZON
	KindTableWait = "tableWait" // UpdateTable, then wait for ACTIVE table and indexes
	KindTTLExpire = "ttlExpire" // put an expired item, wait until TTL deletes it
)

// Op is one generated operation. Body is a JSON template: table names are
// "@@T<slot>@@", ClientRequestTokens "@@TOK<n>@@", replaced per run (Names)
// so that a replay uses fresh tables and tokens.
type Op struct {
	Kind   string          `json:"kind"`
	Target string          `json:"target"`
	Body   json.RawMessage `json:"body"`
	// Pinned ops (CreateTable) are kept by minimization.
	Pinned bool `json:"pinned,omitempty"`
	// Slot is the table the op is about (stream, tableWait, ttlExpire).
	Slot int `json:"slot"`
	// IndexKeys are the key attributes of the index a Query reads: items
	// with equal values come in no guaranteed order.
	IndexKeys []string `json:"indexKeys,omitempty"`
	// Segments is TotalSegments for a parallel scanAll (0: one plain scan).
	Segments int `json:"segments,omitempty"`
	// RangeGSIs are the [hash, sort] attributes of the GSIs with a sort
	// key of the tables a write touches: DynamoDB Local charges them for
	// items that carry only one of the two (known.go).
	RangeGSIs [][2]string `json:"rangeGSIs,omitempty"`
	// NeverStream marks a stream read of a table whose current incarnation
	// never had a stream (known.go).
	NeverStream bool `json:"neverStream,omitempty"`
}

func (o *Op) String() string {
	t := o.Target
	if o.Kind != KindCall {
		t = o.Kind + "(" + o.Target + ")"
	}
	return t + " " + string(o.Body)
}

// Names maps the placeholders of a run to real names.
type Names struct {
	Prefix string // unique per run: table names are Prefix + "_t" + slot
	// Expired is the TTL date of the next ttlExpire op (seconds), set once
	// for both sides.
	Expired int64
	repl    *strings.Replacer
}

// NewNames returns the names of a run with the given unique prefix
// (letters, digits, '_', '-', '.').
func NewNames(prefix string, slots, tokens int) *Names {
	var pairs []string
	for i := 0; i < slots; i++ {
		pairs = append(pairs, fmt.Sprintf("@@T%d@@", i), fmt.Sprintf("%s_t%d", prefix, i))
	}
	for i := tokens - 1; i >= 0; i-- { // longest first: TOK12 before TOK1
		tok := fmt.Sprintf("%s-k%d", prefix, i)
		if len(tok) > 36 {
			tok = tok[len(tok)-36:]
		}
		pairs = append(pairs, fmt.Sprintf("@@TOK%d@@", i), tok)
	}
	return &Names{Prefix: prefix, repl: strings.NewReplacer(pairs...)}
}

// Table is the real name of a slot.
func (n *Names) Table(slot int) string { return fmt.Sprintf("%s_t%d", n.Prefix, slot) }

// Expand replaces the placeholders of a body.
func (n *Names) Expand(body []byte) []byte { return []byte(n.repl.Replace(string(body))) }

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
