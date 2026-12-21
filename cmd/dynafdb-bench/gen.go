package main

import (
	"math"
	"math/rand/v2"
)

// Key generators of the YCSB core workloads (site.ycsb.generator), ported
// with the same constants so that the skew matches YCSB's.

const zipfTheta = 0.99 // YCSB ZipfianGenerator.ZIPFIAN_CONSTANT

// zeta returns sum_{i=from+1}^{to} 1/i^theta added to start.
func zeta(start float64, from, to int64, theta float64) float64 {
	s := start
	for i := from; i < to; i++ {
		s += 1 / math.Pow(float64(i+1), theta)
	}
	return s
}

// Zipfian draws integers in [0, n) with P(i) ~ 1/(i+1)^theta (Gray et al.,
// "Quickly generating billion-record synthetic databases", as YCSB's
// ZipfianGenerator). Item 0 is the most popular. n can grow (Latest): zeta
// is extended incrementally.
type Zipfian struct {
	n                        int64
	theta, alpha, zetan, eta float64
	zeta2                    float64
	countForZeta             int64
}

// NewZipfian builds a generator over [0, n). zetan, when > 0, is a
// precomputed zeta(n) (it costs n calls to math.Pow).
func NewZipfian(n int64, zetan float64) *Zipfian {
	z := &Zipfian{n: n, theta: zipfTheta}
	z.alpha = 1 / (1 - z.theta)
	z.zeta2 = zeta(0, 0, 2, z.theta)
	if zetan > 0 {
		z.zetan = zetan
	} else {
		z.zetan = zeta(0, 0, n, z.theta)
	}
	z.countForZeta = n
	z.eta = (1 - math.Pow(2/float64(n), 1-z.theta)) / (1 - z.zeta2/z.zetan)
	return z
}

// Next draws over [0, n), n >= the generator's current count (the zeta is
// extended when n grew).
func (z *Zipfian) Next(r *rand.Rand, n int64) int64 {
	if n > z.countForZeta {
		z.zetan = zeta(z.zetan, z.countForZeta, n, z.theta)
		z.countForZeta = n
		z.eta = (1 - math.Pow(2/float64(n), 1-z.theta)) / (1 - z.zeta2/z.zetan)
	}
	u := r.Float64()
	uz := u * z.zetan
	if uz < 1 {
		return 0
	}
	if uz < 1+math.Pow(0.5, z.theta) {
		return 1
	}
	v := int64(float64(n) * math.Pow(z.eta*u-z.eta+1, z.alpha))
	if v >= n {
		v = n - 1
	}
	return v
}

// YCSB ScrambledZipfianGenerator: a zipfian over a fixed 10^10 items
// (precomputed zeta), hashed with FNV-1a 64 and reduced modulo the key
// space, so that popular keys are spread over the key space.
const (
	scrambledItemCount = 10_000_000_000
	scrambledZetan     = 26.46902820178302
)

// Scrambled draws popular-but-scattered keys in [0, n).
type Scrambled struct {
	z *Zipfian
	n int64
}

// NewScrambled builds a scrambled zipfian over [0, n).
func NewScrambled(n int64) *Scrambled {
	return &Scrambled{z: NewZipfian(scrambledItemCount, scrambledZetan), n: n}
}

// Next draws a key.
func (s *Scrambled) Next(r *rand.Rand) int64 {
	v := s.z.Next(r, scrambledItemCount)
	return int64(fnv64(uint64(v)) % uint64(s.n))
}

// fnv64 is YCSB's Utils.fnvhash64: FNV-1a over the 8 bytes of v, low byte
// first, made non-negative.
func fnv64(v uint64) uint64 {
	const (
		offset = 0xCBF29CE484222325
		prime  = 1099511628211
	)
	h := uint64(offset)
	for i := 0; i < 8; i++ {
		h ^= v & 0xff
		h *= prime
		v >>= 8
	}
	if int64(h) < 0 {
		return uint64(-int64(h))
	}
	return h
}

// Latest is YCSB's SkewedLatestGenerator: the most recently inserted keys
// are the most popular (max - zipfian(max)).
type Latest struct{ z *Zipfian }

// NewLatest builds a generator; zetan is zeta(n) for the initial key count
// n (shared between clients, computed once).
func NewLatest(n int64, zetan float64) *Latest { return &Latest{z: NewZipfian(n, zetan)} }

// Next draws a key in [0, max).
func (l *Latest) Next(r *rand.Rand, max int64) int64 {
	return max - 1 - l.z.Next(r, max)
}
