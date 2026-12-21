// Tests of stream record keys and value chunking.

package keys

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"testing"
)

func loadGoldenSegments(t *testing.T) map[string]string {
	t.Helper()
	raw, err := os.ReadFile("testdata/order.golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var g struct {
		TotalSegments map[string]string `json:"TotalSegments"`
	}
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatal(err)
	}
	return g.TotalSegments
}

func vsOf(commit uint64, user uint16) Versionstamp {
	var vs Versionstamp
	binary.BigEndian.PutUint64(vs[2:10], commit)
	binary.BigEndian.PutUint16(vs[10:], user)
	return vs
}

func TestStreamKeyPlaceholder(t *testing.T) {
	k, off := StreamKey(tablePrefix, 2, 300, 0x0102, 1)
	if !bytes.Equal(k[:off], StreamShardPrefix(tablePrefix, 2, 300)) {
		t.Fatalf("prefix %x", k[:off])
	}
	if !bytes.Equal(k[off:off+10], bytes.Repeat([]byte{0xFF}, 10)) || k[off+10] != 1 || k[off+11] != 2 {
		t.Fatalf("placeholder %x", k[off:off+12])
	}
	withOff := AppendVersionstampOffset(slices.Clone(k), off)
	if got := binary.LittleEndian.Uint32(withOff[len(k):]); int(got) != off || len(withOff) != len(k)+4 {
		t.Fatalf("offset suffix %x", withOff[len(k):])
	}
	// What FDB writes at commit equals StreamRecordKey with the final stamp.
	vs := vsOf(0xABCDEF, 0x0102)
	committed := slices.Clone(k)
	copy(committed[off:off+10], vs[:10])
	if want := StreamRecordKey(tablePrefix, 2, 300, vs, 1); !bytes.Equal(committed, want) {
		t.Fatalf("committed %x != StreamRecordKey %x", committed, want)
	}
	gen, shard, gvs, chunk, err := DecodeStreamKey(tablePrefix, committed)
	if err != nil || gen != 2 || shard != 300 || gvs != vs || chunk != 1 {
		t.Fatalf("DecodeStreamKey = %d %d %x %d %v", gen, shard, gvs, chunk, err)
	}
	for name, bad := range map[string][]byte{
		"short vs": StreamShardPrefix(tablePrefix, 2, 300),
		"trailing": append(slices.Clone(committed), 0),
		"no chunk": committed[:len(committed)-1],
	} {
		if _, _, _, _, err := DecodeStreamKey(tablePrefix, bad); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestStreamOrderAndRanges(t *testing.T) {
	ffvs := vsOf(7, 7)
	ffvs[0], ffvs[1] = 0xFF, 0xFF // a stamp whose first byte is 0xFF must stay in the shard range
	stamps := []Versionstamp{vsOf(1, 0), vsOf(1, 1), vsOf(1, 0xFFFF), vsOf(2, 0), vsOf(0xFFFFFFFFFF, 5), ffvs}
	var keys [][]byte
	for _, vs := range stamps {
		for c := 0; c < 3; c++ {
			keys = append(keys, StreamRecordKey(tablePrefix, 1, 3, vs, c))
		}
	}
	if !slices.IsSortedFunc(keys, bytes.Compare) {
		t.Fatal("stream keys not in (versionstamp, chunk) order")
	}
	// Records of other shards and generations stay outside.
	others := [][]byte{
		StreamRecordKey(tablePrefix, 1, 2, vsOf(9, 0), 0),
		StreamRecordKey(tablePrefix, 1, 4, vsOf(0, 0), 0),
		StreamRecordKey(tablePrefix, 1, 3<<8, vsOf(0, 0), 0),
		StreamRecordKey(tablePrefix, 1, 0xFF, vsOf(0, 0), 0),
		StreamRecordKey(tablePrefix, 0, 3, vsOf(5, 0), 0),
		StreamRecordKey(tablePrefix, 2, 3, vsOf(5, 0), 0),
	}
	all := slices.Concat(keys, others)
	slices.SortFunc(all, bytes.Compare)
	b, e := StreamShardRange(tablePrefix, 1, 3)
	if i, j := inRange(all, b, e); j-i != len(keys) {
		t.Fatalf("shard range holds %d keys, want %d", j-i, len(keys))
	}
	b, e = StreamGenRange(tablePrefix, 1)
	if i, j := inRange(all, b, e); j-i != len(keys)+4 {
		t.Fatalf("gen range holds %d keys, want %d", j-i, len(keys)+4)
	}
	for idx, vs := range stamps {
		b, e := StreamRangeAt(tablePrefix, 1, 3, vs)
		if i, j := inRange(all, b, e); j-i != 3*(len(stamps)-idx) {
			t.Fatalf("at %x: %d keys", vs, j-i)
		}
		b, e = StreamRangeAfter(tablePrefix, 1, 3, vs)
		if i, j := inRange(all, b, e); j-i != 3*(len(stamps)-idx-1) {
			t.Fatalf("after %x: %d keys", vs, j-i)
		}
	}
	if b, _ := SpaceRange(tablePrefix, TagStream); !bytes.HasPrefix(keys[0], b) {
		t.Fatal("stream key outside its space")
	}
}

func TestChunks(t *testing.T) {
	for _, c := range []struct{ n, want int }{{0, 1}, {1, 1}, {ChunkSize, 1}, {ChunkSize + 1, 2}, {400 * 1024, 5}, {2*400*1024 + 1000, 10}} {
		if got := ChunkCount(c.n); got != c.want {
			t.Errorf("ChunkCount(%d) = %d, want %d", c.n, got, c.want)
		}
		v := make([]byte, c.n)
		for i := range v {
			v[i] = byte(i * 7)
		}
		parts := SplitChunks(v)
		if len(parts) != c.want {
			t.Fatalf("SplitChunks(%d) = %d parts", c.n, len(parts))
		}
		for _, p := range parts {
			if len(p) > ChunkSize || cap(p) > ChunkSize {
				t.Fatalf("chunk of %d bytes (cap %d)", len(p), cap(p))
			}
		}
		if !bytes.Equal(bytes.Join(parts, nil), v) {
			t.Fatalf("SplitChunks(%d) does not join back", c.n)
		}
	}
	if ChunkSize >= 100_000 {
		t.Fatal("ChunkSize must stay under the FDB value limit")
	}
}
