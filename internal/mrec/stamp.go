package mrec

import (
	"encoding/binary"
	"errors"
	"sync"
	"time"
)

// Stamp is the replication version of one item (or of its deletion): a
// hybrid logical clock value and the region that wrote it. Versions are
// totally ordered by (HLC, Region): last writer wins, and two different
// versions never compare equal (one region never gives one item the same
// HLC twice, see Clock and the local write rule in hook.go).
type Stamp struct {
	// HLC is the hybrid logical clock: Unix milliseconds << 16 | a 16-bit
	// logical counter. 0 for an item written before its table became
	// global (it loses against every replicated version).
	HLC uint64
	// Region wrote the version ("" with HLC 0).
	Region string
	// Deleted marks a tombstone.
	Deleted bool
	// Service marks a deletion made by the service itself (TTL).
	Service bool
}

// Less reports whether s is older than o: smaller HLC, or equal HLC and
// smaller region name (the deterministic tie break).
func (s Stamp) Less(o Stamp) bool {
	if s.HLC != o.HLC {
		return s.HLC < o.HLC
	}
	return s.Region < o.Region
}

// Same reports whether s and o are the same version.
func (s Stamp) Same(o Stamp) bool { return s.HLC == o.HLC && s.Region == o.Region }

// Time returns the physical part of the HLC.
func (s Stamp) Time() time.Time { return time.UnixMilli(int64(s.HLC >> 16)) }

const (
	stampFormat byte = 1

	flagDeleted byte = 1 << 0
	flagService byte = 1 << 1
)

var errStamp = errors.New("mrec: corrupt stamp")

// encode: format(1) | HLC (8, big-endian) | flags(1) | region.
func (s Stamp) encode() []byte {
	b := make([]byte, 10, 10+len(s.Region))
	b[0] = stampFormat
	binary.BigEndian.PutUint64(b[1:9], s.HLC)
	if s.Deleted {
		b[9] |= flagDeleted
	}
	if s.Service {
		b[9] |= flagService
	}
	return append(b, s.Region...)
}

func decodeStamp(b []byte) (Stamp, error) {
	if len(b) < 10 || b[0] != stampFormat {
		return Stamp{}, errStamp
	}
	return Stamp{HLC: binary.BigEndian.Uint64(b[1:9]), Deleted: b[9]&flagDeleted != 0,
		Service: b[9]&flagService != 0, Region: string(b[10:])}, nil
}

// HLCOf builds an HLC value from a physical time and a logical counter.
func HLCOf(t time.Time, logical uint16) uint64 { return uint64(t.UnixMilli())<<16 | uint64(logical) }

// Clock is a hybrid logical clock (Kulkarni et al.): Now never goes back,
// is at least the physical time, and is above every value Observe'd. One
// per process (per region in tests); safe for concurrent use.
type Clock struct {
	now func() time.Time

	mu   sync.Mutex
	last uint64
}

// NewClock returns a clock on the physical clock now (time.Now when nil).
func NewClock(now func() time.Time) *Clock {
	if now == nil {
		now = time.Now
	}
	return &Clock{now: now}
}

// Now returns a new HLC value, above every value returned or observed so
// far.
func (c *Clock) Now() uint64 {
	pt := uint64(c.now().UnixMilli()) << 16
	c.mu.Lock()
	defer c.mu.Unlock()
	if pt > c.last {
		c.last = pt
	} else {
		c.last++ // a 16-bit counter overflow carries into the milliseconds
	}
	return c.last
}

// After returns a new HLC value strictly above h (and above Now).
func (c *Clock) After(h uint64) uint64 {
	c.Observe(h)
	return c.Now()
}

// Observe moves the clock to at least h (a received version).
func (c *Clock) Observe(h uint64) {
	c.mu.Lock()
	if h > c.last {
		c.last = h
	}
	c.mu.Unlock()
}
