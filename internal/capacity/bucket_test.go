package capacity

import (
	"context"
	"math"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)

func at(s float64) time.Time { return t0.Add(time.Duration(s * float64(time.Second))) }

func TestBucketRefillAndBurst(t *testing.T) {
	b := NewBucket(5, 300, 1, t0)
	if got := b.Level(t0); got != 5 {
		t.Fatalf("initial level %v, want 5 (1 s of 5/s)", got)
	}
	// Unused capacity accumulates up to 300 s.
	if got := b.Level(at(100)); got != 505 {
		t.Fatalf("level after 100 s %v, want 505", got)
	}
	if got := b.Level(at(1000)); got != 1500 {
		t.Fatalf("level after 1000 s %v, want 1500 (300 s × 5)", got)
	}
	// A clock going back counts as no time.
	if got := b.Level(at(10)); got != 1500 {
		t.Fatalf("level with clock going back %v", got)
	}
}

func TestBucketDebt(t *testing.T) {
	b := NewBucket(5, 300, 1, t0)
	if !b.Allow(t0) {
		t.Fatal("refused with 5 units")
	}
	b.Take(t0, 20) // consumed more than available: debt
	if b.Allow(t0) || b.Level(t0) != -15 {
		t.Fatalf("level %v, want -15 and refused", b.Level(t0))
	}
	// 3 s at 5/s pays 15: still not above zero.
	if b.Allow(at(3)) {
		t.Fatalf("allowed at level %v", b.Level(at(3)))
	}
	if !b.Allow(at(3.2)) {
		t.Fatalf("refused at level %v", b.Level(at(3.2)))
	}
	b.Give(at(3.2), 1e9)
	if b.Level(at(3.2)) != 1500 {
		t.Fatalf("Give exceeded the maximum: %v", b.Level(at(3.2)))
	}
}

func TestBucketSetRate(t *testing.T) {
	b := NewBucket(5, 300, 1, t0)
	b.Take(t0, 105) // level -100
	// UpdateTable to 1000/s: the debt is paid in 0.1 s.
	b.SetRate(t0, 1000, 300, 1)
	if b.Allow(at(0.09)) || !b.Allow(at(0.11)) {
		t.Fatalf("levels %v %v", b.Level(at(0.09)), b.Level(at(0.11)))
	}
	// A higher rate does not mint burst.
	b2 := NewBucket(5, 300, 1, t0)
	b2.SetRate(t0, 1000, 300, 1)
	if got := b2.Level(t0); got != 5 {
		t.Fatalf("level after increase %v, want 5", got)
	}
	// A lower rate clamps.
	b3 := NewBucket(100, 300, 300, t0)
	b3.SetRate(t0, 1, 300, 1)
	if got := b3.Level(t0); got != 300 {
		t.Fatalf("level after decrease %v, want 300", got)
	}
}

func TestBucketUnlimited(t *testing.T) {
	b := NewBucket(0, 300, 1, t0)
	b.Take(t0, 1e9)
	if !b.Allow(t0) || !math.IsInf(b.Level(t0), 1) {
		t.Fatal("unlimited bucket refused")
	}
	b.SetRate(t0, 10, 300, 1)
	if got := b.Level(t0); got != 10 {
		t.Fatalf("level after limiting %v, want 10", got)
	}
	b.SetRate(t0, -1, 300, 1)
	if !b.Unlimited() {
		t.Fatal("-1 should be unlimited")
	}
}

// Admitted throughput over a long run equals the rate, whatever the cost
// of each request and however often requests are attempted.
func TestBucketLongRunRate(t *testing.T) {
	b := NewBucket(5, 2, 0, t0)
	admitted := 0.0
	for ms := 0; ms < 600_000; ms++ { // 600 s, a request attempted every ms
		now := t0.Add(time.Duration(ms) * time.Millisecond)
		if b.Allow(now) {
			b.Take(now, 3)
			admitted += 3
		}
	}
	rate := admitted / 600
	if math.Abs(rate-5)/5 > 0.01 {
		t.Fatalf("admitted %.3f units/s, want 5", rate)
	}
}

type fakeGate struct{}

func (fakeGate) Admit(string, Kind, []float64) (int, error) { return 0, nil }

func TestGateContext(t *testing.T) {
	ctx := context.Background()
	if GateFrom(ctx) != nil {
		t.Fatal("gate without WithGate")
	}
	if GateFrom(WithGate(ctx, fakeGate{})) == nil {
		t.Fatal("gate lost")
	}
}
