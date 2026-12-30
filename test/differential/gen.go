package differential

import (
	"encoding/base64"
	"fmt"
	"math/rand"
	"strings"
)

// Slots is the number of tables per episode.
const Slots = 2

type indexModel struct {
	name, hash, hashType, rng, rngType string
	proj                               string
	include                            []string
	local                              bool
}

func (ix *indexModel) keys() []string {
	k := []string{ix.hash}
	if ix.rng != "" {
		k = append(k, ix.rng)
	}
	return k
}

type tableModel struct {
	slot              int
	exists            bool
	hashType, rngType string // rngType "" without a sort key
	lsis, gsis        []*indexModel
	stream            string // view type, "" when disabled
	hadStream         bool   // a stream was enabled since the table was created
	ttl               bool   // TTL enabled on "exp"
	provisioned       bool
}

// Gen generates the ops of one episode from a seed. It keeps a small
// model of the tables (schemas, indexes, stream, TTL) to write mostly
// meaningful requests; it never looks at answers.
type Gen struct {
	r      *rand.Rand
	tables []*tableModel
	tokens int
	// lastTxn is the body of the last TransactWriteItems with a token,
	// replayed now and then (idempotent retry or parameter mismatch).
	lastTxn map[string]any
}

// NewGen returns a generator for one episode.
func NewGen(seed int64) *Gen {
	g := &Gen{r: rand.New(rand.NewSource(seed))}
	for i := 0; i < Slots; i++ {
		g.tables = append(g.tables, &tableModel{slot: i})
	}
	return g
}

// Tokens is the number of ClientRequestToken placeholders used so far.
func (g *Gen) Tokens() int { return g.tokens }

func (g *Gen) p(x float64) bool         { return g.r.Float64() < x }
func (g *Gen) pick(xs ...string) string { return xs[g.r.Intn(len(xs))] }
func (g *Gen) tname(slot int) string    { return fmt.Sprintf("@@T%d@@", slot) }

// Episode returns n ops: the tables are created first (pinned), then random
// operations, then a final read of every table and stream.
func (g *Gen) Episode(n int) []*Op {
	var ops []*Op
	for _, t := range g.tables {
		ops = append(ops, g.createTable(t))
		if g.p(0.35) {
			ops = append(ops, g.ttlUpdate(t, true))
		}
	}
	for len(ops) < n-2*Slots {
		ops = append(ops, g.Next())
	}
	for _, t := range g.tables {
		ops = append(ops, &Op{Kind: KindScanAll, Target: "Scan", Slot: t.slot, Body: mustJSON(map[string]any{"TableName": g.tname(t.slot), "ReturnConsumedCapacity": "TOTAL"})})
		ops = append(ops, &Op{Kind: KindStream, Target: "GetRecords", Slot: t.slot, NeverStream: !t.hadStream, Body: mustJSON(map[string]any{"TableName": g.tname(t.slot)})})
	}
	return ops
}

// ---- values

var (
	skS = []string{"x", "y", "xa", "xb", "ya", "z"}
	skN = []string{"0", "1", "2", "3", "5", "1.5", "-2", "10"}
	pkS = []string{"a", "b", "c", "d", "e", "f"}
	pkN = []string{"1", "2", "3", "4", "-1", "2.5"}
	bin = [][]byte{{1}, {2}, {3}, {0, 1}, {0xff}, {1, 0}}
)

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

func (g *Gen) keyVal(typ string, sort bool) map[string]any {
	switch typ {
	case "N":
		if sort {
			return map[string]any{"N": g.pick(skN...)}
		}
		return map[string]any{"N": g.pick(pkN...)}
	case "B":
		return map[string]any{"B": b64(bin[g.r.Intn(len(bin))])}
	default:
		if sort {
			return map[string]any{"S": g.pick(skS...)}
		}
		return map[string]any{"S": g.pick(pkS...)}
	}
}

func (g *Gen) key(t *tableModel) map[string]any {
	k := map[string]any{"pk": g.keyVal(t.hashType, false)}
	if t.rngType != "" {
		k["sk"] = g.keyVal(t.rngType, true)
	}
	if g.p(0.01) { // invalid key: wrong type, missing or extra attribute
		switch g.r.Intn(3) {
		case 0:
			k["pk"] = map[string]any{"BOOL": true}
		case 1:
			if t.rngType != "" {
				delete(k, "sk")
			} else {
				k["sk"] = map[string]any{"S": "x"}
			}
		default:
			k["n"] = map[string]any{"N": "1"}
		}
	}
	return k
}

func (g *Gen) num() string {
	return g.pick("0", "1", "2", "3", "5", "7", "-1", "1.5", "100", "12345678901234567890")
}

func (g *Gen) attr(name string) map[string]any {
	switch name {
	case "n":
		return map[string]any{"N": g.num()}
	case "s", "a", "b":
		return map[string]any{"S": g.pick("x", "y", "xy", "hello", "", "zz")}
	case "ss":
		return map[string]any{"SS": g.subset("x", "y", "z")}
	case "ns":
		return map[string]any{"NS": g.subset("1", "2", "3", "1.5")}
	case "bs":
		return map[string]any{"BS": []string{b64(bin[0]), b64(bin[4])}[:1+g.r.Intn(2)]}
	case "l":
		var l []any
		for i := g.r.Intn(4); i > 0; i-- {
			l = append(l, g.scalar())
		}
		if l == nil {
			l = []any{}
		}
		return map[string]any{"L": l}
	case "m":
		m := map[string]any{"x": map[string]any{"N": g.num()}}
		if g.p(0.5) {
			m["y"] = map[string]any{"S": g.pick("p", "q")}
		}
		if g.p(0.3) {
			m["z"] = map[string]any{"M": map[string]any{"w": map[string]any{"N": "1"}}}
		}
		return map[string]any{"M": m}
	case "flag":
		return map[string]any{"BOOL": g.p(0.5)}
	case "nul":
		return map[string]any{"NULL": true}
	case "bb":
		return map[string]any{"B": b64(bin[g.r.Intn(len(bin))])}
	case "exp": // TTL: far future, more than five years old, or not a number
		switch {
		case g.p(0.1):
			return map[string]any{"S": "soon"}
		case g.p(0.2):
			return map[string]any{"N": g.pick("1000000000", "1200000000")}
		default:
			return map[string]any{"N": g.pick("4102444800", "4102444801", "4200000000.5")}
		}
	case "gk": // GSI g1 hash, S
		switch {
		case g.p(0.04):
			return map[string]any{"N": "1"}
		case g.p(0.03):
			return map[string]any{"S": ""}
		}
		return map[string]any{"S": g.pick("gsi1", "gsi2", "gsi3")}
	case "gs": // GSI g1 range, N
		if g.p(0.04) {
			return map[string]any{"S": "bad"}
		}
		return map[string]any{"N": g.pick("1", "2", "3")}
	case "gk2": // GSI g2 hash, N
		if g.p(0.03) {
			return map[string]any{"S": "seven"}
		}
		return map[string]any{"N": g.pick("7", "8")}
	case "lk": // LSI ls1 range, S
		if g.p(0.04) {
			return map[string]any{"N": "3"}
		}
		return map[string]any{"S": g.pick("l1", "l2", "l3")}
	case "big":
		size := 1000 + g.r.Intn(4000)
		if g.p(0.2) {
			size = 60000 + g.r.Intn(120000)
		}
		if g.p(0.02) {
			size = 410000
		}
		return map[string]any{"S": strings.Repeat(g.pick("a", "b"), size)}
	}
	return map[string]any{"S": "?"}
}

func (g *Gen) scalar() map[string]any {
	switch g.r.Intn(4) {
	case 0:
		return map[string]any{"N": g.num()}
	case 1:
		return map[string]any{"S": g.pick("x", "y")}
	case 2:
		return map[string]any{"BOOL": true}
	}
	return map[string]any{"NULL": true}
}

func (g *Gen) subset(xs ...string) []string {
	var out []string
	for _, x := range xs {
		if g.p(0.5) {
			out = append(out, x)
		}
	}
	if len(out) == 0 {
		out = []string{xs[g.r.Intn(len(xs))]}
	}
	return out
}

var plainAttrs = []string{"n", "s", "ss", "ns", "l", "m", "flag", "nul", "bb", "a", "b", "bs"}

func (g *Gen) item(t *tableModel) map[string]any {
	it := g.key(t)
	for _, a := range plainAttrs {
		if g.p(0.35) {
			it[a] = g.attr(a)
		}
	}
	for _, a := range []string{"gk", "gs", "gk2", "lk"} {
		if g.p(0.65) {
			it[a] = g.attr(a)
		}
	}
	if g.p(0.4) {
		it["exp"] = g.attr("exp")
	}
	if g.p(0.03) {
		it["big"] = g.attr("big")
	}
	return it
}

// ---- expressions

type exprB struct {
	g      *Gen
	names  map[string]any
	values map[string]any
	n      int
}

func (g *Gen) newExpr() *exprB {
	return &exprB{g: g, names: map[string]any{}, values: map[string]any{}}
}

func (e *exprB) name(a string) string {
	if e.g.p(0.4) {
		e.names["#"+a] = a
		return "#" + a
	}
	return a
}

func (e *exprB) val(v map[string]any) string {
	e.n++
	k := fmt.Sprintf(":v%d", e.n)
	e.values[k] = v
	return k
}

func (e *exprB) put(body map[string]any) {
	if len(e.names) > 0 {
		body["ExpressionAttributeNames"] = e.names
	}
	if len(e.values) > 0 {
		body["ExpressionAttributeValues"] = e.values
	}
}

var condAttrs = []string{"n", "s", "ss", "l", "m", "flag", "gk", "gs", "exp", "pk", "a"}

// cond returns a condition or filter expression.
func (e *exprB) cond(depth int) string {
	g := e.g
	if depth < 2 && g.p(0.25) {
		op := g.pick("AND", "OR")
		return "(" + e.cond(depth+1) + ") " + op + " " + e.cond(depth+1)
	}
	if depth < 2 && g.p(0.08) {
		return "NOT " + e.cond(depth+1)
	}
	a := g.pick(condAttrs...)
	switch g.r.Intn(11) {
	case 0:
		return "attribute_exists(" + e.name(a) + ")"
	case 1:
		return "attribute_not_exists(" + e.name(a) + ")"
	case 2, 3:
		return e.name("n") + " " + g.pick("=", "<>", "<", "<=", ">", ">=") + " " + e.val(map[string]any{"N": g.num()})
	case 4:
		return e.name("n") + " BETWEEN " + e.val(map[string]any{"N": "0"}) + " AND " + e.val(map[string]any{"N": g.pick("3", "10", "-5")})
	case 5:
		return "begins_with(" + e.name(g.pick("s", "a", "gk")) + ", " + e.val(map[string]any{"S": g.pick("x", "h", "g", "")}) + ")"
	case 6:
		return "contains(" + e.name(g.pick("ss", "s", "l")) + ", " + e.val(map[string]any{"S": g.pick("x", "y")}) + ")"
	case 7:
		return "size(" + e.name(g.pick("s", "ss", "l", "m", "n")) + ") " + g.pick(">", "<=", "=") + " " + e.val(map[string]any{"N": g.pick("0", "1", "2")})
	case 8:
		return "attribute_type(" + e.name(a) + ", " + e.val(map[string]any{"S": g.pick("N", "S", "SS", "L", "M", "BOOL", "NULL", "X")}) + ")"
	case 9:
		return e.name("s") + " IN (" + e.val(map[string]any{"S": "x"}) + ", " + e.val(map[string]any{"S": "hello"}) + ")"
	default:
		if g.p(0.5) {
			return e.name("m") + ".x " + g.pick("=", ">") + " " + e.val(map[string]any{"N": g.num()})
		}
		return e.name("l") + "[0] = " + e.val(g.scalar())
	}
}

// update returns an UpdateExpression of one to three clauses.
func (e *exprB) update(t *tableModel) string {
	g := e.g
	var set, remove, add, del []string
	used := map[string]bool{}
	for i := 1 + g.r.Intn(3); i > 0; i-- {
		switch g.r.Intn(12) {
		case 0, 1:
			a := g.pick("n", "s", "flag", "gk", "gs", "gk2", "lk", "exp", "a", "b", "nul", "bb")
			if used[a] {
				continue
			}
			used[a] = true
			v := g.attr(a)
			if a == "lk" && len(t.lsis) > 0 {
				// DynamoDB Local stores an LSI sort key of the wrong type
				// set by UpdateItem (we refuse it, package index doc.go):
				// the states would diverge.
				v = map[string]any{"S": g.pick("l1", "l2", "l3")}
			}
			set = append(set, e.name(a)+" = "+e.val(v))
		case 2:
			if used["n"] {
				continue
			}
			used["n"] = true
			op := g.pick("+", "-")
			if g.p(0.5) {
				set = append(set, e.name("n")+" = "+e.name("n")+" "+op+" "+e.val(map[string]any{"N": g.num()}))
			} else {
				set = append(set, e.name("n")+" = if_not_exists("+e.name("n")+", "+e.val(map[string]any{"N": "0"})+") "+op+" "+e.val(map[string]any{"N": "1"}))
			}
		case 3:
			if used["l"] {
				continue
			}
			used["l"] = true
			set = append(set, e.name("l")+" = list_append(if_not_exists("+e.name("l")+", "+e.val(map[string]any{"L": []any{}})+"), "+e.val(map[string]any{"L": []any{g.scalar()}})+")")
		case 4:
			if used["m"] {
				continue
			}
			used["m"] = true
			set = append(set, e.name("m")+"."+g.pick("x", "y", "new")+" = "+e.val(g.scalar()))
		case 5:
			if used["l"] {
				continue
			}
			used["l"] = true
			set = append(set, e.name("l")+"["+g.pick("0", "1", "5")+"] = "+e.val(g.scalar()))
		case 6, 7:
			a := g.pick("n", "s", "ss", "gk", "gs", "lk", "exp", "m", "l", "a", "big")
			if used[a] {
				continue
			}
			used[a] = true
			if a == "l" && g.p(0.5) {
				remove = append(remove, e.name("l")+"[0]")
				continue
			}
			remove = append(remove, e.name(a))
		case 8:
			a := g.pick("n", "ss", "ns")
			if used[a] {
				continue
			}
			used[a] = true
			v := g.attr(a)
			if a == "n" {
				v = map[string]any{"N": g.pick("1", "-1", "2.5")}
			}
			add = append(add, e.name(a)+" "+e.val(v))
		case 9:
			a := g.pick("ss", "ns")
			if used[a] {
				continue
			}
			used[a] = true
			del = append(del, e.name(a)+" "+e.val(g.attr(a)))
		case 10:
			if t.rngType != "" && g.p(0.2) { // updating a key attribute: error
				set = append(set, e.name("sk")+" = "+e.val(g.keyVal(t.rngType, true)))
				continue
			}
			if used["big"] {
				continue
			}
			used["big"] = true
			set = append(set, e.name("big")+" = "+e.val(g.attr("big")))
		default:
			a := g.pick("ss", "s", "n")
			if used[a] {
				continue
			}
			used[a] = true
			set = append(set, e.name(a)+" = "+e.val(g.attr(a)))
		}
	}
	var parts []string
	if len(set) > 0 {
		parts = append(parts, "SET "+strings.Join(set, ", "))
	}
	if len(remove) > 0 {
		parts = append(parts, "REMOVE "+strings.Join(remove, ", "))
	}
	if len(add) > 0 {
		parts = append(parts, "ADD "+strings.Join(add, ", "))
	}
	if len(del) > 0 {
		parts = append(parts, "DELETE "+strings.Join(del, ", "))
	}
	if len(parts) == 0 {
		parts = append(parts, "SET "+e.name("s")+" = "+e.val(g.attr("s")))
	}
	g.r.Shuffle(len(parts), func(i, j int) { parts[i], parts[j] = parts[j], parts[i] })
	return strings.Join(parts, " ")
}

// onlyExisting adds attribute_exists(pk) to the condition of an update that
// only removes: on an absent item the real service (and dynafdb) writes
// nothing, DynamoDB Local creates the item, and the two sides would diverge
// for the rest of the episode.
func onlyExisting(body map[string]any) {
	u, _ := body["UpdateExpression"].(string)
	if strings.Contains(u, "SET ") || strings.Contains(u, "ADD ") {
		return
	}
	cond := "attribute_exists(pk)"
	if c, ok := body["ConditionExpression"].(string); ok {
		cond += " AND (" + c + ")"
	}
	body["ConditionExpression"] = cond
}

func (e *exprB) projection() string {
	g := e.g
	var ps []string
	for _, a := range []string{"pk", "sk", "n", "s", "l[0]", "m.x", "gk", "gs", "ss", "lk", "a"} {
		if g.p(0.3) {
			if i := strings.IndexAny(a, "[."); i > 0 {
				ps = append(ps, e.name(a[:i])+a[i:])
			} else {
				ps = append(ps, e.name(a))
			}
		}
	}
	if len(ps) == 0 {
		ps = append(ps, e.name("n"))
	}
	return strings.Join(ps, ", ")
}

// ---- schema

func (g *Gen) createTable(t *tableModel) *Op {
	t.exists = true
	t.hashType = g.pick("S", "S", "S", "N", "N", "B")
	t.rngType = ""
	if g.p(0.75) {
		t.rngType = g.pick("N", "N", "S", "S", "B")
	}
	t.lsis, t.gsis, t.stream, t.ttl = nil, nil, "", false
	t.provisioned = g.p(0.3)
	defs := map[string]string{"pk": t.hashType}
	if t.rngType != "" {
		defs["sk"] = t.rngType
		if g.p(0.5) {
			t.lsis = append(t.lsis, &indexModel{name: "lsi1", hash: "pk", hashType: t.hashType, rng: "lk", rngType: "S", local: true})
		}
		if g.p(0.25) {
			t.lsis = append(t.lsis, &indexModel{name: "lsi2", hash: "pk", hashType: t.hashType, rng: "n", rngType: "N", local: true})
		}
	}
	if g.p(0.65) {
		ix := &indexModel{name: "gsi1", hash: "gk", hashType: "S"}
		if g.p(0.6) {
			ix.rng, ix.rngType = "gs", "N"
		}
		t.gsis = append(t.gsis, ix)
	}
	if g.p(0.3) {
		t.gsis = append(t.gsis, &indexModel{name: "gsi2", hash: "gk2", hashType: "N"})
	}
	for _, ix := range append(append([]*indexModel{}, t.lsis...), t.gsis...) {
		g.projection(ix)
		defs[ix.hash] = ix.hashType
		if ix.rng != "" {
			defs[ix.rng] = ix.rngType
		}
	}
	body := map[string]any{"TableName": g.tname(t.slot)}
	var ad []any
	for _, a := range []string{"pk", "sk", "lk", "n", "gk", "gs", "gk2"} {
		if typ, ok := defs[a]; ok {
			ad = append(ad, map[string]any{"AttributeName": a, "AttributeType": typ})
		}
	}
	body["AttributeDefinitions"] = ad
	ks := []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}}
	if t.rngType != "" {
		ks = append(ks, map[string]any{"AttributeName": "sk", "KeyType": "RANGE"})
	}
	body["KeySchema"] = ks
	pt := map[string]any{"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
	if t.provisioned {
		body["ProvisionedThroughput"] = pt
	} else {
		body["BillingMode"] = "PAY_PER_REQUEST"
	}
	if len(t.lsis) > 0 {
		var l []any
		for _, ix := range t.lsis {
			l = append(l, ixBody(ix, nil))
		}
		body["LocalSecondaryIndexes"] = l
	}
	if len(t.gsis) > 0 {
		var l []any
		for _, ix := range t.gsis {
			var p map[string]any
			if t.provisioned {
				p = pt
			}
			l = append(l, ixBody(ix, p))
		}
		body["GlobalSecondaryIndexes"] = l
	}
	if g.p(0.5) {
		t.stream = g.pick("KEYS_ONLY", "NEW_IMAGE", "OLD_IMAGE", "NEW_AND_OLD_IMAGES")
		body["StreamSpecification"] = map[string]any{"StreamEnabled": true, "StreamViewType": t.stream}
	}
	t.hadStream = t.stream != ""
	return &Op{Kind: KindCall, Target: "CreateTable", Body: mustJSON(body), Pinned: true, Slot: t.slot}
}

func (g *Gen) projection(ix *indexModel) {
	ix.proj = g.pick("ALL", "KEYS_ONLY", "INCLUDE")
	if ix.proj == "INCLUDE" {
		ix.include = []string{"a", "n"}[:1+g.r.Intn(2)]
	}
}

func ixBody(ix *indexModel, pt map[string]any) map[string]any {
	ks := []any{map[string]any{"AttributeName": ix.hash, "KeyType": "HASH"}}
	if ix.rng != "" {
		ks = append(ks, map[string]any{"AttributeName": ix.rng, "KeyType": "RANGE"})
	}
	p := map[string]any{"ProjectionType": ix.proj}
	if ix.proj == "INCLUDE" {
		p["NonKeyAttributes"] = ix.include
	}
	b := map[string]any{"IndexName": ix.name, "KeySchema": ks, "Projection": p}
	if pt != nil {
		b["ProvisionedThroughput"] = pt
	}
	return b
}

// ---- operations

func (g *Gen) table() *tableModel { return g.tables[g.r.Intn(len(g.tables))] }

func (g *Gen) rcc() string {
	return g.pick("NONE", "TOTAL", "INDEXES", "INDEXES", "")
}

func setRCC(body map[string]any, v string) {
	if v != "" {
		body["ReturnConsumedCapacity"] = v
	}
}

// Next returns one random operation.
func (g *Gen) Next() *Op {
	op := g.next()
	switch op.Target {
	case "PutItem", "UpdateItem", "DeleteItem":
		op.RangeGSIs = g.rangeGSIs(g.tables[op.Slot])
	case "BatchWriteItem", "TransactWriteItems":
		for _, t := range g.liveTables() {
			op.RangeGSIs = append(op.RangeGSIs, g.rangeGSIs(t)...)
		}
	}
	if op.Kind == KindStream {
		op.NeverStream = !g.tables[op.Slot].hadStream
	}
	return op
}

// rangeGSIs lists the [hash, sort] attributes of the GSIs of t that have
// a sort key.
func (g *Gen) rangeGSIs(t *tableModel) [][2]string {
	var out [][2]string
	for _, ix := range t.gsis {
		if ix.rng != "" {
			out = append(out, [2]string{ix.hash, ix.rng})
		}
	}
	return out
}

func (g *Gen) next() *Op {
	t := g.table()
	if !t.exists {
		return g.createTable(t)
	}
	switch w := g.r.Intn(1000); {
	case w < 170:
		return g.putItem(t)
	case w < 350:
		return g.updateItem(t)
	case w < 420:
		return g.deleteItem(t)
	case w < 500:
		return g.getItem(t)
	case w < 640:
		return g.query(t)
	case w < 690:
		return g.scan(t)
	case w < 750:
		return g.batchWrite()
	case w < 790:
		return g.batchGet()
	case w < 880:
		return g.transactWrite()
	case w < 910:
		return g.transactGet()
	case w < 930:
		return &Op{Kind: KindStream, Target: "GetRecords", Slot: t.slot, Body: mustJSON(map[string]any{"TableName": g.tname(t.slot)})}
	case w < 945:
		return g.updateTable(t)
	case w < 955:
		return g.ttlUpdate(t, !t.ttl)
	case w < 962:
		return &Op{Kind: KindCall, Target: "DescribeTimeToLive", Slot: t.slot, Body: mustJSON(map[string]any{"TableName": g.tname(t.slot)})}
	case w < 972:
		return &Op{Kind: KindCall, Target: "DescribeTable", Slot: t.slot, Body: mustJSON(map[string]any{"TableName": g.tname(t.slot)})}
	case w < 978:
		// DynamoDB Local never deletes expired items of a table with a
		// secondary index, LSI or GSI (probed 2026-12-21); the real
		// service does. Not generated there, or the two sides would
		// diverge for the rest of the episode.
		if t.ttl && len(t.lsis) == 0 && len(t.gsis) == 0 {
			it := g.key(t)
			for k, v := range it {
				if _, ok := v.(map[string]any)["BOOL"]; ok || k == "n" {
					return g.putItem(t)
				}
			}
			it["exp"] = map[string]any{"N": "@@EXPIRED@@"}
			if g.p(0.5) {
				it["gk"] = g.attr("gk")
			}
			return &Op{Kind: KindTTLExpire, Target: "PutItem", Slot: t.slot, Body: mustJSON(map[string]any{"TableName": g.tname(t.slot), "Item": it})}
		}
		return g.putItem(t)
	case w < 981:
		t.exists = false
		return &Op{Kind: KindCall, Target: "DeleteTable", Slot: t.slot, Body: mustJSON(map[string]any{"TableName": g.tname(t.slot)})}
	default:
		return g.oddity(t)
	}
}

func (g *Gen) putItem(t *tableModel) *Op {
	body := map[string]any{"TableName": g.tname(t.slot), "Item": g.item(t)}
	e := g.newExpr()
	if g.p(0.3) {
		body["ConditionExpression"] = e.cond(0)
	}
	e.put(body)
	if g.p(0.4) {
		body["ReturnValues"] = g.pick("NONE", "ALL_OLD")
	}
	if g.p(0.2) {
		body["ReturnValuesOnConditionCheckFailure"] = "ALL_OLD"
	}
	if g.p(0.1) {
		body["ReturnItemCollectionMetrics"] = "SIZE"
	}
	setRCC(body, g.rcc())
	return &Op{Kind: KindCall, Target: "PutItem", Slot: t.slot, Body: mustJSON(body)}
}

func (g *Gen) updateItem(t *tableModel) *Op {
	body := map[string]any{"TableName": g.tname(t.slot), "Key": g.key(t)}
	e := g.newExpr()
	body["UpdateExpression"] = e.update(t)
	if g.p(0.3) {
		body["ConditionExpression"] = e.cond(0)
	}
	onlyExisting(body)
	e.put(body)
	if g.p(0.5) {
		body["ReturnValues"] = g.pick("NONE", "ALL_OLD", "UPDATED_OLD", "ALL_NEW", "UPDATED_NEW")
	}
	if g.p(0.15) {
		body["ReturnValuesOnConditionCheckFailure"] = "ALL_OLD"
	}
	if g.p(0.1) {
		body["ReturnItemCollectionMetrics"] = "SIZE"
	}
	setRCC(body, g.rcc())
	return &Op{Kind: KindCall, Target: "UpdateItem", Slot: t.slot, Body: mustJSON(body)}
}

func (g *Gen) deleteItem(t *tableModel) *Op {
	body := map[string]any{"TableName": g.tname(t.slot), "Key": g.key(t)}
	e := g.newExpr()
	if g.p(0.3) {
		body["ConditionExpression"] = e.cond(0)
	}
	e.put(body)
	if g.p(0.4) {
		body["ReturnValues"] = g.pick("NONE", "ALL_OLD")
	}
	if g.p(0.15) {
		body["ReturnValuesOnConditionCheckFailure"] = "ALL_OLD"
	}
	setRCC(body, g.rcc())
	return &Op{Kind: KindCall, Target: "DeleteItem", Slot: t.slot, Body: mustJSON(body)}
}

func (g *Gen) getItem(t *tableModel) *Op {
	body := map[string]any{"TableName": g.tname(t.slot), "Key": g.key(t)}
	e := g.newExpr()
	if g.p(0.3) {
		body["ProjectionExpression"] = e.projection()
	}
	e.put(body)
	if g.p(0.3) {
		body["ConsistentRead"] = true
	}
	setRCC(body, g.rcc())
	return &Op{Kind: KindCall, Target: "GetItem", Slot: t.slot, Body: mustJSON(body)}
}

func (g *Gen) readIndex(t *tableModel) *indexModel {
	all := append(append([]*indexModel{}, t.lsis...), t.gsis...)
	if len(all) == 0 || g.p(0.45) {
		return nil
	}
	return all[g.r.Intn(len(all))]
}

func (g *Gen) query(t *tableModel) *Op {
	body := map[string]any{"TableName": g.tname(t.slot)}
	e := g.newExpr()
	hash, hashType, rng, rngType := "pk", t.hashType, "sk", t.rngType
	var keysAttrs []string
	ix := g.readIndex(t)
	if ix != nil {
		body["IndexName"] = ix.name
		hash, hashType, rng, rngType = ix.hash, ix.hashType, ix.rng, ix.rngType
		keysAttrs = ix.keys()
	}
	hv := g.keyVal(hashType, false)
	switch hash {
	case "gk", "gk2":
		hv = g.attr(hash)
	}
	kc := e.name(hash) + " = " + e.val(hv)
	if rng != "" && g.p(0.6) {
		var rv func() map[string]any
		switch rng {
		case "lk":
			rv = func() map[string]any { return map[string]any{"S": g.pick("l1", "l2", "l3", "l")} }
		case "gs":
			rv = func() map[string]any { return map[string]any{"N": g.pick("1", "2", "3")} }
		case "n":
			rv = func() map[string]any { return map[string]any{"N": g.num()} }
		default:
			rv = func() map[string]any { return g.keyVal(rngType, true) }
		}
		r := e.name(rng)
		switch g.r.Intn(8) {
		case 0:
			kc += " AND " + r + " BETWEEN " + e.val(rv()) + " AND " + e.val(rv())
		case 1:
			v := rv()
			if rngType == "S" && g.p(0.8) {
				v = map[string]any{"S": g.pick("x", "y", "l", "")}
			}
			kc += " AND begins_with(" + r + ", " + e.val(v) + ")"
		default:
			kc += " AND " + r + " " + g.pick("=", "<", "<=", ">", ">=") + " " + e.val(rv())
		}
	}
	if g.p(0.15) {
		kc = strings.Replace(kc, " AND ", " and ", 1)
	}
	body["KeyConditionExpression"] = kc
	if g.p(0.35) {
		body["FilterExpression"] = e.cond(1)
	}
	switch {
	case g.p(0.2):
		body["ProjectionExpression"] = e.projection()
	case g.p(0.1):
		body["Select"] = "COUNT"
	case ix != nil && g.p(0.1):
		body["Select"] = g.pick("ALL_PROJECTED_ATTRIBUTES", "ALL_ATTRIBUTES")
	}
	e.put(body)
	if g.p(0.3) {
		body["ScanIndexForward"] = false
	}
	if g.p(0.45) {
		body["Limit"] = 1 + g.r.Intn(4)
	}
	if g.p(0.15) {
		body["ConsistentRead"] = true
	}
	setRCC(body, g.rcc())
	return &Op{Kind: KindQueryAll, Target: "Query", Slot: t.slot, Body: mustJSON(body), IndexKeys: keysAttrs}
}

func (g *Gen) scan(t *tableModel) *Op {
	body := map[string]any{"TableName": g.tname(t.slot)}
	e := g.newExpr()
	if ix := g.readIndex(t); ix != nil && g.p(0.6) {
		body["IndexName"] = ix.name
	}
	if g.p(0.4) {
		body["FilterExpression"] = e.cond(1)
	}
	switch {
	case g.p(0.2):
		body["ProjectionExpression"] = e.projection()
	case g.p(0.1):
		body["Select"] = "COUNT"
	}
	e.put(body)
	if g.p(0.4) {
		body["Limit"] = 1 + g.r.Intn(5)
	}
	if g.p(0.15) {
		body["ConsistentRead"] = true
	}
	setRCC(body, g.rcc())
	op := &Op{Kind: KindScanAll, Target: "Scan", Slot: t.slot}
	if g.p(0.3) {
		op.Segments = 2 + g.r.Intn(3)
	}
	op.Body = mustJSON(body)
	return op
}

func keyString(k map[string]any) string { return string(mustJSON(k)) }

func (g *Gen) liveTables() []*tableModel {
	var l []*tableModel
	for _, t := range g.tables {
		if t.exists {
			l = append(l, t)
		}
	}
	return l
}

func (g *Gen) batchWrite() *Op {
	req := map[string]any{}
	seen := map[string]bool{}
	for _, t := range g.liveTables() {
		if len(req) > 0 && g.p(0.5) {
			continue
		}
		var l []any
		for i := 1 + g.r.Intn(6); i > 0; i-- {
			var r map[string]any
			var k map[string]any
			if g.p(0.65) {
				it := g.item(t)
				delete(it, "big")
				k = it
				r = map[string]any{"PutRequest": map[string]any{"Item": it}}
			} else {
				k = g.key(t)
				r = map[string]any{"DeleteRequest": map[string]any{"Key": k}}
			}
			ks := keyString(map[string]any{"pk": k["pk"], "sk": k["sk"]})
			if seen[ks] && g.p(0.9) {
				continue
			}
			seen[ks] = true
			l = append(l, r)
		}
		if len(l) > 0 {
			req[g.tname(t.slot)] = l
		}
		clear(seen)
	}
	body := map[string]any{"RequestItems": req}
	setRCC(body, g.rcc())
	return &Op{Kind: KindCall, Target: "BatchWriteItem", Body: mustJSON(body)}
}

func (g *Gen) batchGet() *Op {
	req := map[string]any{}
	for _, t := range g.liveTables() {
		if len(req) > 0 && g.p(0.5) {
			continue
		}
		seen := map[string]bool{}
		var keys []any
		for i := 1 + g.r.Intn(6); i > 0; i-- {
			k := g.key(t)
			ks := keyString(k)
			if seen[ks] && g.p(0.9) {
				continue
			}
			seen[ks] = true
			keys = append(keys, k)
		}
		ka := map[string]any{"Keys": keys}
		e := g.newExpr()
		if g.p(0.3) {
			ka["ProjectionExpression"] = e.projection()
		}
		e.put(ka)
		if g.p(0.3) {
			ka["ConsistentRead"] = true
		}
		req[g.tname(t.slot)] = ka
	}
	body := map[string]any{"RequestItems": req}
	setRCC(body, g.rcc())
	return &Op{Kind: KindBatchGet, Target: "BatchGetItem", Body: mustJSON(body)}
}

func (g *Gen) transactWrite() *Op {
	if g.lastTxn != nil && g.p(0.15) {
		body := g.lastTxn
		if g.p(0.3) { // same token, other request: IdempotentParameterMismatch
			body = g.transactWriteBody()
			body["ClientRequestToken"] = g.lastTxn["ClientRequestToken"]
		}
		return &Op{Kind: KindCall, Target: "TransactWriteItems", Body: mustJSON(body)}
	}
	body := g.transactWriteBody()
	if g.p(0.25) {
		body["ClientRequestToken"] = fmt.Sprintf("@@TOK%d@@", g.tokens)
		g.tokens++
		g.lastTxn = body
	}
	return &Op{Kind: KindCall, Target: "TransactWriteItems", Body: mustJSON(body)}
}

func (g *Gen) transactWriteBody() map[string]any {
	var items []any
	seen := map[string]bool{}
	for i := 1 + g.r.Intn(4); i > 0; i-- {
		t := g.liveTables()[g.r.Intn(len(g.liveTables()))]
		e := g.newExpr()
		a := map[string]any{"TableName": g.tname(t.slot)}
		var kind string
		var k map[string]any
		switch g.r.Intn(8) {
		case 0, 1, 2:
			kind = "Put"
			it := g.item(t)
			delete(it, "big")
			a["Item"] = it
			k = it
		case 3, 4, 5:
			kind = "Update"
			k = g.key(t)
			a["Key"] = k
			a["UpdateExpression"] = e.update(t)
		case 6:
			kind = "Delete"
			k = g.key(t)
			a["Key"] = k
		default:
			kind = "ConditionCheck"
			k = g.key(t)
			a["Key"] = k
			a["ConditionExpression"] = e.cond(0)
		}
		if kind != "ConditionCheck" && g.p(0.35) {
			a["ConditionExpression"] = e.cond(0)
		}
		if g.p(0.2) {
			a["ReturnValuesOnConditionCheckFailure"] = "ALL_OLD"
		}
		if kind == "Update" {
			onlyExisting(a)
		}
		e.put(a)
		ks := fmt.Sprint(t.slot) + keyString(map[string]any{"pk": k["pk"], "sk": k["sk"]})
		if seen[ks] && g.p(0.85) {
			continue
		}
		seen[ks] = true
		items = append(items, map[string]any{kind: a})
	}
	body := map[string]any{"TransactItems": items}
	setRCC(body, g.rcc())
	return body
}

func (g *Gen) transactGet() *Op {
	var items []any
	for i := 1 + g.r.Intn(4); i > 0; i-- {
		t := g.liveTables()[g.r.Intn(len(g.liveTables()))]
		a := map[string]any{"TableName": g.tname(t.slot), "Key": g.key(t)}
		if g.p(0.3) {
			e := g.newExpr()
			a["ProjectionExpression"] = e.projection()
			e.put(a)
		}
		items = append(items, map[string]any{"Get": a})
	}
	body := map[string]any{"TransactItems": items}
	setRCC(body, g.rcc())
	return &Op{Kind: KindCall, Target: "TransactGetItems", Body: mustJSON(body)}
}

func (g *Gen) updateTable(t *tableModel) *Op {
	body := map[string]any{"TableName": g.tname(t.slot)}
	var g3 *indexModel
	for _, ix := range t.gsis {
		if ix.name == "gsi3" {
			g3 = ix
		}
	}
	switch {
	case g.p(0.5):
		// Toggle the stream (or change its view type: an error when on).
		if t.stream != "" {
			if g.p(0.85) {
				body["StreamSpecification"] = map[string]any{"StreamEnabled": false}
				t.stream = ""
			} else {
				body["StreamSpecification"] = map[string]any{"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}
			}
		} else {
			t.stream = g.pick("KEYS_ONLY", "NEW_IMAGE", "OLD_IMAGE", "NEW_AND_OLD_IMAGES")
			body["StreamSpecification"] = map[string]any{"StreamEnabled": true, "StreamViewType": t.stream}
			t.hadStream = true
		}
		return &Op{Kind: KindCall, Target: "UpdateTable", Slot: t.slot, Body: mustJSON(body)}
	case g3 == nil:
		ix := &indexModel{name: "gsi3", hash: "a", hashType: "S"}
		if g.p(0.5) {
			ix.rng, ix.rngType = "n", "N"
		}
		g.projection(ix)
		t.gsis = append(t.gsis, ix)
		var pt map[string]any
		if t.provisioned {
			pt = map[string]any{"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
		}
		ad := []any{map[string]any{"AttributeName": "a", "AttributeType": "S"}}
		if ix.rng != "" {
			ad = append(ad, map[string]any{"AttributeName": "n", "AttributeType": "N"})
		}
		body["AttributeDefinitions"] = ad
		body["GlobalSecondaryIndexUpdates"] = []any{map[string]any{"Create": ixBody(ix, pt)}}
	default:
		for i, ix := range t.gsis {
			if ix == g3 {
				t.gsis = append(t.gsis[:i:i], t.gsis[i+1:]...)
				break
			}
		}
		body["GlobalSecondaryIndexUpdates"] = []any{map[string]any{"Delete": map[string]any{"IndexName": "gsi3"}}}
	}
	return &Op{Kind: KindTableWait, Target: "UpdateTable", Slot: t.slot, Body: mustJSON(body)}
}

func (g *Gen) ttlUpdate(t *tableModel, enable bool) *Op {
	t.ttl = enable
	spec := map[string]any{"Enabled": enable, "AttributeName": "exp"}
	if g.p(0.05) {
		spec["AttributeName"] = "other"
	}
	return &Op{Kind: KindCall, Target: "UpdateTimeToLive", Slot: t.slot, Body: mustJSON(map[string]any{"TableName": g.tname(t.slot), "TimeToLiveSpecification": spec})}
}

// oddity returns a request that DynamoDB rejects: syntax errors, unused
// or missing placeholders, reserved words, bad enums, missing tables.
func (g *Gen) oddity(t *tableModel) *Op {
	body := map[string]any{"TableName": g.tname(t.slot), "Key": g.key(t)}
	target := "UpdateItem"
	switch g.r.Intn(9) {
	case 0:
		body["UpdateExpression"] = "SET n = "
	case 1:
		body["UpdateExpression"] = "SET n = :v"
		body["ExpressionAttributeValues"] = map[string]any{":v": map[string]any{"N": "1"}, ":unused": map[string]any{"S": "x"}}
	case 2:
		body["UpdateExpression"] = "SET data = :v"
		body["ExpressionAttributeValues"] = map[string]any{":v": map[string]any{"N": "1"}}
	case 3:
		body["UpdateExpression"] = "SET #x = :v"
		body["ExpressionAttributeValues"] = map[string]any{":v": map[string]any{"N": "1"}}
	case 4:
		target = "GetItem"
		body["ProjectionExpression"] = "n, n"
	case 5:
		target = "DeleteItem"
		body["ReturnValues"] = "ALL_NEW"
	case 6:
		target = "Query"
		delete(body, "Key")
		body["KeyConditionExpression"] = "n = :v"
		body["ExpressionAttributeValues"] = map[string]any{":v": map[string]any{"N": "1"}}
	case 7:
		target = "PutItem"
		delete(body, "Key")
		body["TableName"] = "@@T0@@-missing"
		body["Item"] = map[string]any{"pk": map[string]any{"S": "a"}}
	default:
		target = "UpdateItem"
		body["UpdateExpression"] = "SET n = :v REMOVE n"
		body["ExpressionAttributeValues"] = map[string]any{":v": map[string]any{"N": "1"}}
	}
	return &Op{Kind: KindCall, Target: target, Slot: t.slot, Body: mustJSON(body)}
}
