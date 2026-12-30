package streams

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

func TestSeqFormat(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	var prev keys.Versionstamp
	prevS := FormatSeq(prev)
	if prevS != strings.Repeat("0", SeqDigits) {
		t.Fatalf("zero = %q", prevS)
	}
	var max keys.Versionstamp
	for i := range max {
		max[i] = 0xFF
	}
	if s := FormatSeq(max); len(s) != SeqDigits || s != "79228162514264337593543950335" {
		t.Fatalf("max = %q", s)
	}
	for i := 0; i < 5000; i++ {
		var vs keys.Versionstamp
		for j := range vs {
			vs[j] = byte(r.IntN(256))
		}
		if r.IntN(2) == 0 {
			vs = prev
			vs[11]++
		}
		s := FormatSeq(vs)
		if len(s) != SeqDigits {
			t.Fatalf("len(%q)", s)
		}
		back, ok := ParseSeq(s)
		if !ok || back != vs {
			t.Fatalf("ParseSeq(%q) = %x, %v", s, back, ok)
		}
		if got, want := strings.Compare(s, prevS), bytes.Compare(vs[:], prev[:]); got != want {
			t.Fatalf("order %q vs %q = %d, want %d", s, prevS, got, want)
		}
		prev, prevS = vs, s
	}
	for _, bad := range []string{"", "12a", "-1", "79228162514264337593543950336", " 1"} {
		if _, ok := ParseSeq(bad); ok {
			t.Errorf("ParseSeq(%q) accepted", bad)
		}
	}
	// Local's 21-digit numbers parse (leading zeros).
	if vs, ok := ParseSeq("000000000000000001765"); !ok || vs[11] != 0xE5 || vs[10] != 0x06 {
		t.Fatalf("21 digits: %x %v", vs, ok)
	}
}

func TestShardID(t *testing.T) {
	g := &Gen{Num: 0x1_0007, Shards: 300, CreatedMs: 1797849793608}
	id := ShardID(g, 258)
	if id != "shardId-00000001797849793608-00070102" || len(id) < 28 || len(id) > 65 {
		t.Fatalf("ShardID = %q", id)
	}
	ms, g16, sh, ok := ParseShardID(id)
	if !ok || ms != g.CreatedMs || g16 != 7 || sh != 258 {
		t.Fatalf("ParseShardID = %d %d %d %v", ms, g16, sh, ok)
	}
	s := &Stream{Gens: []*Gen{g}}
	if gg, i, ok := s.FindShard(id); !ok || gg != g || i != 258 {
		t.Fatal("FindShard")
	}
	for _, bad := range []string{"", "short", "shardId-00000001797849793608-0007010", "shardId-00000001797849793608-0007010G",
		"shardId-00000001797849793608-0007012C", "shardId-00000001797849793608-00070FFF", "shardId-0000000179784979360-000701020"} {
		if _, _, ok := s.FindShard(bad); ok {
			t.Errorf("FindShard(%q) found", bad)
		}
	}
	// Generation then shard order.
	g2 := &Gen{Num: 0x1_0008, Shards: 2, CreatedMs: g.CreatedMs + 1}
	if !(ShardID(g, 299) < ShardID(g2, 0) && ShardID(g, 2) < ShardID(g, 10)) {
		t.Fatal("ShardIds do not sort by generation and shard")
	}
}

func TestRecordCodec(t *testing.T) {
	key := types.Item{"pk": types.S("a"), "sk": types.N("1")}
	old := types.Item{"pk": types.S("a"), "sk": types.N("1"), "v": types.N("1.5"), "l": types.L(types.Null(), types.Bool(true))}
	nw := types.Item{"pk": types.S("a"), "sk": types.N("1"), "g": types.S("y")}
	now := time.Date(2026, 12, 21, 10, 43, 13, 599e6, time.UTC)
	ks, os, ns := int64(types.ItemSize(key)), int64(types.ItemSize(old)), int64(types.ItemSize(nw))
	if ks != 7 || ns != 9 {
		t.Fatalf("sizes %d %d", ks, ns)
	}
	for _, c := range []struct {
		view     string
		old, new types.Item
		event    string
		size     int64
		hasNew   bool
		hasOld   bool
	}{
		{ViewBoth, nil, old, EventInsert, ks + os, true, false},
		{ViewBoth, old, nw, EventModify, ks + os + ns, true, true},
		{ViewBoth, nw, nil, EventRemove, ks + ns, false, true},
		{ViewKeysOnly, old, nw, EventModify, ks, false, false},
		{ViewNew, old, nw, EventModify, ks + ns, true, false},
		{ViewOld, old, nw, EventModify, ks + os, false, true},
	} {
		r := newRecord(c.view, key, c.old, c.new, c.view == ViewOld, now)
		if r.Event != c.event || r.SizeBytes != c.size || (r.New != nil) != c.hasNew || (r.Old != nil) != c.hasOld {
			t.Fatalf("%s %s: %+v", c.view, c.event, r)
		}
		enc := r.encode()
		ms, err := recordTime(enc)
		if err != nil || ms != now.UnixMilli() {
			t.Fatalf("recordTime = %d, %v", ms, err)
		}
		back, err := decodeRecord(enc)
		if err != nil || back.Event != r.Event || back.Service != r.Service || back.SizeBytes != r.SizeBytes ||
			!types.EqualItems(back.Keys, key) || !types.EqualItems(back.New, r.New) || !types.EqualItems(back.Old, r.Old) {
			t.Fatalf("decode: %+v, %v", back, err)
		}
		for i := 0; i < len(enc); i++ {
			if _, err := decodeRecord(enc[:i]); err == nil {
				t.Fatalf("truncated record of %d bytes decoded", i)
			}
		}
		var vs keys.Versionstamp
		vs[3] = 9
		out := r.render("tid", "us-east-1", c.view, vs)
		if got := out.Dynamodb.ApproximateCreationDateTime.Time; !got.Equal(time.Date(2026, 12, 21, 10, 43, 13, 0, time.UTC)) {
			t.Fatalf("ApproximateCreationDateTime %v", got)
		}
		if (out.UserIdentity != nil) != r.Service || *out.EventVersion != "1.1" || *out.EventSource != "aws:dynamodb" || len(*out.EventID) != 36 {
			t.Fatalf("render: %+v", out)
		}
	}
}

func TestIterator(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef")
	arn := "arn:aws:dynamodb:us-east-1:000000000000:table/t/stream/2026-12-21T10:43:13.599"
	p := position{TableID: "6f1c-uuid", Gen: 70000, Shard: 65535, After: true, IssuedMs: 1797849793608}
	p.VS[0], p.VS[11] = 0xFF, 7
	it := encodeIterator(key, arn, p)
	if len(it) > MaxIteratorLen || !strings.HasPrefix(it, arn+"|1|") {
		t.Fatalf("iterator %q", it)
	}
	a, q, ok := decodeIterator(key, it)
	if !ok || a != arn || q != p {
		t.Fatalf("decode = %q %+v %v", a, q, ok)
	}
	// Tampering: another ARN, key or payload byte.
	if _, _, ok := decodeIterator(key, strings.Replace(it, "table/t/", "table/u/", 1)); ok {
		t.Fatal("ARN change accepted")
	}
	if _, _, ok := decodeIterator([]byte("other"), it); ok {
		t.Fatal("other key accepted")
	}
	raw, _ := base64.StdEncoding.DecodeString(it[len(arn)+3:])
	for i := range raw {
		b := bytes.Clone(raw)
		b[i] ^= 1
		if _, _, ok := decodeIterator(key, arn+"|1|"+base64.StdEncoding.EncodeToString(b)); ok {
			t.Fatalf("byte %d flip accepted", i)
		}
	}
	for _, bad := range []string{"", "garbage", arn, arn + "|1|", arn + "|001|Z2FyYmFnZQ==", arn + "|2|" + it[len(arn)+3:]} {
		if _, _, ok := decodeIterator(key, bad); ok {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestTrimmedAt(t *testing.T) {
	var trim keys.Versionstamp
	trim[11] = 10
	at := func(n byte, after bool) position {
		var p position
		p.VS[11], p.After = n, after
		return p
	}
	for _, c := range []struct {
		p    position
		want bool
	}{
		{at(9, false), true}, {at(10, false), false}, {at(11, false), false},
		{at(8, true), true}, {at(9, true), false}, {at(10, true), false},
	} {
		if got := trimmedAt(c.p, trim); got != c.want {
			t.Errorf("trimmedAt(%d after=%v) = %v", c.p.VS[11], c.p.After, got)
		}
	}
	if trimmedAt(at(0, false), keys.Versionstamp{}) {
		t.Error("zero trim")
	}
}

func TestStateHelpers(t *testing.T) {
	st := &State{NextGen: 1}
	if st.Current() != nil {
		t.Fatal("empty state has a current stream")
	}
	g1 := &Gen{Num: 1, Shards: 4, CreatedMs: 10}
	s1 := &Stream{Label: "a", Gens: []*Gen{g1}}
	st.Streams = append(st.Streams, s1)
	if st.Current() != s1 || s1.Open() != g1 || s1.Status() != StatusEnabled {
		t.Fatal("enabled stream")
	}
	g1.Closed = true
	if s1.Open() != nil {
		t.Fatal("closed generation is open")
	}
	s1.Disabled = time.Unix(1, 0)
	if st.Current() != nil || s1.Status() != StatusDisabled {
		t.Fatal("disabled stream")
	}
	if st.lastCreatedMs() != 10 {
		t.Fatal("lastCreatedMs")
	}
	c := st.clone()
	c.Streams[0].Gens[0].Shards = 99
	if g1.Shards != 4 {
		t.Fatal("clone shares generations")
	}
}

// TestOldStateSeqUnchanged: a generation stored without seqOffset (a split
// child written before the offset was inherited) keeps showing its raw
// versionstamps, so the sequence numbers already handed out still decode.
func TestOldStateSeqUnchanged(t *testing.T) {
	var st State
	if err := json.Unmarshal([]byte(`{"nextGen":4,"streams":[{"label":"l","viewType":"KEYS_ONLY","gens":[
		{"num":1,"shards":1,"createdMs":1,"closed":true},
		{"num":2,"shards":1,"createdMs":2,"parent":1,"closed":true,"seqOffset":1099511627776},
		{"num":3,"shards":2,"createdMs":3,"parent":2}]}]}`), &st); err != nil {
		t.Fatal(err)
	}
	vs := keys.Versionstamp{0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9}
	_, g3 := st.Gen(3)
	if g3.expose(vs) != vs {
		t.Fatalf("gen 3 shows %x", g3.expose(vs))
	}
	if back, ok := g3.stored(vs); !ok || back != vs {
		t.Fatalf("gen 3 stored %x %v", back, ok)
	}
	_, g2 := st.Gen(2)
	if back, ok := g2.stored(g2.expose(vs)); !ok || back != vs || g2.expose(vs) == vs {
		t.Fatalf("gen 2 round trip %x %v", back, ok)
	}
}
