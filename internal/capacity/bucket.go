package capacity

import (
	"math"
	"time"
)

// DefaultBurstSeconds is how much unused capacity a bucket keeps: DynamoDB
// "currently retains up to five minutes (300 seconds) of unused read and
// write capacity" (developer guide, burst capacity).
const DefaultBurstSeconds = 300

// Bucket is a token bucket of capacity units: it fills at Rate units per
// second up to Rate × BurstSeconds, a request is admitted while the level
// is above zero (Allow), and what the request really consumed is taken
// afterwards (Take), which may leave the level negative: the debt is paid
// back by the refill before anything else is admitted, as DynamoDB does
// (the exact cost of a request is only known once it ran).
//
// A Bucket is not safe for concurrent use; the caller locks. Times are
// passed in (injectable clock); a time before the last one counts as no
// elapsed time.
type Bucket struct {
	rate  float64 // units per second; <= 0 means unlimited
	burst float64 // seconds of rate kept
	level float64
	last  time.Time
}

// NewBucket returns a bucket of rate units per second keeping burst seconds
// of unused capacity (burst <= 0 takes DefaultBurstSeconds), holding
// initial seconds of capacity at now (clamped to [0, burst]).
//
// A rate <= 0 is unlimited: Allow is always true.
func NewBucket(rate, burst, initial float64, now time.Time) *Bucket {
	if burst <= 0 {
		burst = DefaultBurstSeconds
	}
	b := &Bucket{rate: rate, burst: burst, last: now}
	b.level = math.Min(math.Max(initial, 0), burst) * math.Max(rate, 0)
	return b
}

// Unlimited reports whether the bucket never refuses.
func (b *Bucket) Unlimited() bool { return b.rate <= 0 }

// Rate is the refill rate in units per second (<= 0: unlimited).
func (b *Bucket) Rate() float64 { return b.rate }

// Max is the most the bucket holds: Rate × burst seconds.
func (b *Bucket) Max() float64 { return math.Max(b.rate, 0) * b.burst }

func (b *Bucket) refill(now time.Time) {
	if now.After(b.last) {
		if b.rate > 0 {
			b.level = math.Min(b.level+now.Sub(b.last).Seconds()*b.rate, b.Max())
		}
		b.last = now
	}
}

// Level returns the units available at now (negative while in debt;
// +Inf when unlimited).
func (b *Bucket) Level(now time.Time) float64 {
	if b.Unlimited() {
		return math.Inf(1)
	}
	b.refill(now)
	return b.level
}

// Allow reports whether a request may run at now: the level is above zero.
func (b *Bucket) Allow(now time.Time) bool { return b.Unlimited() || b.Level(now) > 0 }

// Take removes units (consumed or reserved) at now; the level may go
// negative. Unlimited buckets ignore it.
func (b *Bucket) Take(now time.Time, units float64) {
	if b.Unlimited() {
		return
	}
	b.refill(now)
	b.level -= units
}

// Give puts back units taken by Take (a reservation released), up to the
// maximum.
func (b *Bucket) Give(now time.Time, units float64) {
	if b.Unlimited() {
		return
	}
	b.refill(now)
	b.level = math.Min(b.level+units, b.Max())
}

// SetRate changes the rate and burst at now: what accumulated so far at the
// old rate is kept, clamped to the new maximum but never topped up (a
// higher rate refills faster, it does not mint burst). A bucket that was
// unlimited starts at initial seconds of the new rate.
func (b *Bucket) SetRate(now time.Time, rate, burst, initial float64) {
	if burst <= 0 {
		burst = DefaultBurstSeconds
	}
	if b.Unlimited() {
		*b = *NewBucket(rate, burst, initial, now)
		return
	}
	b.refill(now)
	b.rate, b.burst, b.last = rate, burst, now
	if rate > 0 {
		b.level = math.Min(b.level, b.Max())
	}
}
