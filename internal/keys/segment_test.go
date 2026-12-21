// Tests of parallel scan segments: full coverage, no overlap, balance.

package keys

import (
	"bytes"
	"math/rand/v2"
	"strings"
	"testing"
)

func TestSegmentBoundsCoverage(t *testing.T) {
	for _, total := range []int{1, 2, 3, 7, 1000, 4096, 999_983, MaxTotalSegments} {
		minW, maxW := hashSpace/uint64(total), (hashSpace+uint64(total)-1)/uint64(total)
		var prevHi uint64
		for seg := 0; seg < total; seg++ {
			lo, hi, err := SegmentBounds(seg, total)
			if err != nil {
				t.Fatal(err)
			}
			if lo != prevHi {
				t.Fatalf("total %d segment %d: lo %d != previous hi %d", total, seg, lo, prevHi)
			}
			if w := hi - lo; w < minW || w > maxW || w == 0 {
				t.Fatalf("total %d segment %d: width %d not in [%d, %d]", total, seg, w, minW, maxW)
			}
			prevHi = hi
		}
		if prevHi != hashSpace {
			t.Fatalf("total %d: last hi %d", total, prevHi)
		}
	}
}

func TestSegmentOf(t *testing.T) {
	r := rand.New(rand.NewPCG(13, 14))
	for i := 0; i < 20000; i++ {
		total := 1 + r.IntN(MaxTotalSegments)
		if i%4 == 0 {
			total = 1 + r.IntN(10)
		}
		var h uint32
		switch i % 3 {
		case 0:
			h = r.Uint32()
		case 1: // a segment boundary
			lo, _, _ := SegmentBounds(r.IntN(total), total)
			h = uint32(lo)
		case 2: // just before a boundary
			_, hi, _ := SegmentBounds(r.IntN(total), total)
			h = uint32(hi - 1)
		}
		seg := SegmentOf(h, total)
		lo, hi, err := SegmentBounds(seg, total)
		if err != nil || uint64(h) < lo || uint64(h) >= hi {
			t.Fatalf("SegmentOf(%d, %d) = %d with bounds [%d, %d) %v", h, total, seg, lo, hi, err)
		}
	}
	if SegmentOf(^uint32(0), MaxTotalSegments) != MaxTotalSegments-1 || SegmentOf(0, MaxTotalSegments) != 0 {
		t.Fatal("SegmentOf extremes")
	}
}

func TestSegmentRangeKeys(t *testing.T) {
	space := ItemSpace(tablePrefix)
	end, _ := Strinc(space)
	for _, total := range []int{1, 2, 3, 7, 1000} {
		var prevEnd []byte
		for seg := 0; seg < total; seg++ {
			b, e, err := SegmentRange(tablePrefix, seg, total)
			if err != nil {
				t.Fatal(err)
			}
			if seg == 0 && !bytes.Equal(b, append(clone(space), 0, 0, 0, 0)) {
				t.Fatalf("total %d: first begin %x", total, b)
			}
			if seg > 0 && !bytes.Equal(b, prevEnd) {
				t.Fatalf("total %d segment %d: begin %x != previous end %x", total, seg, b, prevEnd)
			}
			if bytes.Compare(b, e) >= 0 {
				t.Fatalf("total %d segment %d: empty range", total, seg)
			}
			prevEnd = e
		}
		if !bytes.Equal(prevEnd, end) {
			t.Fatalf("total %d: last end %x, want %x", total, prevEnd, end)
		}
	}
	// Every item key falls in exactly the segment of its hash.
	r := rand.New(rand.NewPCG(15, 16))
	for i := 0; i < 2000; i++ {
		pk := string(randBytes(r, []byte{0, 'a', 'b', 0x7F}, 6))
		k := mustItemKey(t, ksB, item(pk, []byte{0xFF}), 0)
		h := Hash32(AppendS(nil, pk))
		total := 1 + r.IntN(50)
		for seg := 0; seg < total; seg++ {
			b, e, _ := SegmentRange(tablePrefix, seg, total)
			in := bytes.Compare(k, b) >= 0 && bytes.Compare(k, e) < 0
			if in != (seg == SegmentOf(h, total)) {
				t.Fatalf("pk %q hash %#x total %d segment %d: in=%v", pk, h, total, seg, in)
			}
		}
	}
	// Index spaces work the same way.
	b, e, err := SpaceSegmentRange(GSISpace(tablePrefix, 2), 0, 1)
	if err != nil || !bytes.HasPrefix(b, GSISpace(tablePrefix, 2)) || bytes.Compare(b, e) >= 0 {
		t.Fatalf("SpaceSegmentRange = %x %x %v", b, e, err)
	}
}

func TestSegmentErrors(t *testing.T) {
	for _, c := range [][2]int{{0, 0}, {0, MaxTotalSegments + 1}, {-1, 3}, {3, 3}, {0, -1}} {
		if _, _, err := SegmentBounds(c[0], c[1]); err == nil {
			t.Errorf("SegmentBounds(%d, %d) accepted", c[0], c[1])
		}
		if _, _, err := SegmentRange(tablePrefix, c[0], c[1]); err == nil {
			t.Errorf("SegmentRange(%d, %d) accepted", c[0], c[1])
		}
	}
}

// MaxTotalSegments matches the limit observed on DynamoDB Local.
func TestMaxTotalSegmentsGolden(t *testing.T) {
	g := loadGoldenSegments(t)
	if g["1000000/999999"] != "ok" {
		t.Fatalf("golden: 1000000 segments not accepted: %q", g["1000000/999999"])
	}
	if !strings.Contains(g["1000001/0"], "less than or equal to 1000000") {
		t.Fatalf("golden: unexpected message %q", g["1000001/0"])
	}
	if MaxTotalSegments != 1_000_000 {
		t.Fatal("MaxTotalSegments drifted from DynamoDB")
	}
}
