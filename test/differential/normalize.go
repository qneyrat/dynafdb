package differential

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// volatile fields differ by nature (dates, identities, ARNs, positions in
// a stream) and are dropped wherever they appear.
var volatile = map[string]bool{
	"CreationDateTime": true, "TableArn": true, "TableId": true, "IndexArn": true,
	"LatestStreamArn": true, "LatestStreamLabel": true, "StreamArn": true, "StreamLabel": true,
	"LastIncreaseDateTime": true, "LastDecreaseDateTime": true, "NumberOfDecreasesToday": true,
	"LastUpdateToPayPerRequestDateTime": true, "ApproximateCreationDateTime": true,
	"SequenceNumber": true, "eventID": true, "ShardId": true, "ParentShardId": true,
	"ShardIterator": true, "NextShardIterator": true, "SequenceNumberRange": true,
	"awsRegion": true, "eventSourceARN": true, "LastEvaluatedShardId": true,
	"LastEvaluatedStreamArn": true,
}

// Norm turns an answer into a comparable value: volatile fields removed,
// JSON numbers as float64; an error is {"error": type, "message": msg} plus
// its CancellationReasons and Item.
func Norm(r Resp) any {
	if r.Err != nil {
		return map[string]any{"transport": r.Err.Error()}
	}
	if r.Status != 200 {
		out := map[string]any{"error": r.ErrType(), "message": r.ErrMessage(), "status": float64(r.Status / 100 * 100)}
		for _, k := range []string{"CancellationReasons", "Item"} {
			if v, ok := r.Body[k]; ok {
				out[k] = clean(v)
			}
		}
		return out
	}
	return clean(r.Body)
}

func clean(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			if volatile[k] {
				continue
			}
			c := clean(e)
			if l, ok := c.([]any); ok {
				switch k {
				case "SS", "NS", "BS":
					// Sets have no order.
					sortCanon(l)
				case "AttributeDefinitions":
					// DynamoDB Local reorders them after UpdateTable; the
					// order carries no meaning.
					sortBy(l, "AttributeName")
				case "GlobalSecondaryIndexes", "LocalSecondaryIndexes":
					// DynamoDB Local lists LSIs in its own order.
					sortBy(l, "IndexName")
				case "ConsumedCapacity":
					// One entry per table, in no documented order.
					sortBy(l, "TableName")
				}
			}
			out[k] = c
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = clean(e)
		}
		return out
	case json.Number:
		f, err := x.Float64()
		if err != nil {
			return x.String()
		}
		return f
	}
	return v
}

// canon is a canonical JSON text (sorted keys) used to sort multisets.
func canon(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func sortBy(l []any, field string) {
	sort.SliceStable(l, func(i, j int) bool {
		a, _ := l[i].(map[string]any)
		b, _ := l[j].(map[string]any)
		return canon(a[field]) < canon(b[field])
	})
}

func sortCanon(l []any) {
	sort.SliceStable(l, func(i, j int) bool { return canon(l[i]) < canon(l[j]) })
}

// sortTies sorts items within runs of equal values of the given attributes
// (index keys: DynamoDB guarantees no order among them). If an item lacks
// one of them, the whole list is sorted.
func sortTies(items []any, attrs []string) {
	keyOf := func(it any) (string, bool) {
		m, _ := it.(map[string]any)
		var parts []string
		for _, a := range attrs {
			v, ok := m[a]
			if !ok {
				return "", false
			}
			parts = append(parts, canon(v))
		}
		return strings.Join(parts, "|"), true
	}
	for _, it := range items {
		if _, ok := keyOf(it); !ok {
			sortCanon(items)
			return
		}
	}
	for i := 0; i < len(items); {
		k, _ := keyOf(items[i])
		j := i + 1
		for j < len(items) {
			kj, _ := keyOf(items[j])
			if kj != k {
				break
			}
			j++
		}
		sortCanon(items[i:j])
		i = j
	}
}

// Diff is one difference between the oracle's and our answer.
type Diff struct {
	Path   string `json:"path"`
	Oracle any    `json:"oracle"`
	Ours   any    `json:"ours"`
}

func (d Diff) String() string {
	return fmt.Sprintf("%s: oracle=%s ours=%s", d.Path, short(d.Oracle), short(d.Ours))
}

func short(v any) string {
	if v == nil {
		return "<absent>"
	}
	s := canon(v)
	if len(s) > 300 {
		s = s[:300] + "..."
	}
	return s
}

// Compare lists the differences between two normalized values.
func Compare(oracle, ours any) []Diff {
	var out []Diff
	compare("", oracle, ours, &out)
	return out
}

func compare(path string, a, b any, out *[]Diff) {
	switch x := a.(type) {
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok {
			*out = append(*out, Diff{path, a, b})
			return
		}
		keys := map[string]bool{}
		for k := range x {
			keys[k] = true
		}
		for k := range y {
			keys[k] = true
		}
		ks := make([]string, 0, len(keys))
		for k := range keys {
			ks = append(ks, k)
		}
		sort.Strings(ks)
		for _, k := range ks {
			p := k
			if path != "" {
				p = path + "." + k
			}
			va, oka := x[k]
			vb, okb := y[k]
			switch {
			case !oka:
				*out = append(*out, Diff{p, nil, vb})
			case !okb:
				*out = append(*out, Diff{p, va, nil})
			default:
				compare(p, va, vb, out)
			}
		}
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			*out = append(*out, Diff{path, a, b})
			return
		}
		for i := range x {
			compare(fmt.Sprintf("%s[%d]", path, i), x[i], y[i], out)
		}
	default:
		if canon(a) != canon(b) {
			*out = append(*out, Diff{path, a, b})
		}
	}
}

var (
	indexRE = regexp.MustCompile(`\[\d+\]`)
	tableRE = regexp.MustCompile(`df[a-z]+[0-9a-f]+_[a-z]\d+(_m\d+)?_t(\d+)`)
)

// GenericPath replaces list indexes by [*] and the table names of a run by
// their slot placeholder, so that a replay on fresh tables has the same
// signature.
func GenericPath(p string) string {
	return tableRE.ReplaceAllString(indexRE.ReplaceAllString(p, "[*]"), "@@T$2@@")
}
