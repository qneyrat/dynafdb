package placement

import "sync"

// cache keeps the directory entries a process has seen, unbound names
// included (nil entry). It never expires: the router refreshes an entry
// from the directory when a cell answers that the table is not there, so
// correctness does not depend on freshness (doc.go). It is bounded: past
// max entries, an arbitrary tenth (at least one entry) is dropped.
type cache struct {
	mu  sync.RWMutex
	m   map[string]*Entry
	max int
}

func newCache(max int) *cache {
	if max <= 0 {
		max = 100_000
	}
	return &cache{m: map[string]*Entry{}, max: max}
}

func (c *cache) get(name string) (*Entry, bool) {
	c.mu.RLock()
	e, ok := c.m[name]
	c.mu.RUnlock()
	return e, ok
}

func (c *cache) put(name string, e *Entry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.m[name]; !ok && len(c.m) >= c.max {
		drop := max(c.max/10, 1)
		for k := range c.m {
			if drop <= 0 {
				break
			}
			delete(c.m, k)
			drop--
		}
	}
	c.m[name] = e
}

func (c *cache) len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.m)
}
