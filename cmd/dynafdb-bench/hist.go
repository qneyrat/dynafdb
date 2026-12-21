package main

import (
	"math/bits"
	"time"
)

// Hist is a log-linear latency histogram in nanoseconds: values below 64
// are exact, above that each power of two is split in 64 buckets, so a
// quantile is within 1.6 % of the true value. Not safe for concurrent use:
// each client goroutine owns its histograms and they are merged at the
// end.
type Hist struct {
	counts [64 * subBuckets]uint32
	n      uint64
	sum    float64
	max    int64
}

const (
	subBits    = 6
	subBuckets = 1 << subBits
)

func bucketOf(v int64) int {
	if v < subBuckets {
		if v < 0 {
			return 0
		}
		return int(v)
	}
	e := bits.Len64(uint64(v)) - 1 // >= subBits
	sub := int(uint64(v)>>(e-subBits)) & (subBuckets - 1)
	return (e-subBits+1)*subBuckets + sub
}

// bucketMid is the middle of bucket i's range.
func bucketMid(i int) int64 {
	if i < subBuckets {
		return int64(i)
	}
	e := i/subBuckets + subBits - 1
	sub := int64(i % subBuckets)
	lo := (int64(1) << e) + sub<<(e-subBits)
	return lo + (int64(1)<<(e-subBits))/2
}

// Record adds one latency.
func (h *Hist) Record(d time.Duration) {
	v := int64(d)
	h.counts[bucketOf(v)]++
	h.n++
	h.sum += float64(v)
	if v > h.max {
		h.max = v
	}
}

// Merge adds o's counts to h.
func (h *Hist) Merge(o *Hist) {
	for i, c := range o.counts {
		h.counts[i] += c
	}
	h.n += o.n
	h.sum += o.sum
	if o.max > h.max {
		h.max = o.max
	}
}

// Count is the number of recorded values.
func (h *Hist) Count() uint64 { return h.n }

// Quantile returns the q-quantile (0 < q <= 1).
func (h *Hist) Quantile(q float64) time.Duration {
	if h.n == 0 {
		return 0
	}
	rank := uint64(q*float64(h.n) + 0.5)
	if rank < 1 {
		rank = 1
	}
	var seen uint64
	for i, c := range h.counts {
		seen += uint64(c)
		if seen >= rank {
			m := bucketMid(i)
			if m > h.max {
				m = h.max
			}
			return time.Duration(m)
		}
	}
	return time.Duration(h.max)
}

// Mean is the average latency.
func (h *Hist) Mean() time.Duration {
	if h.n == 0 {
		return 0
	}
	return time.Duration(h.sum / float64(h.n))
}

// Max is the largest recorded latency.
func (h *Hist) Max() time.Duration { return time.Duration(h.max) }
