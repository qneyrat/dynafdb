package placement

import (
	"strconv"
	"testing"
)

// TestCacheBound: the cache never holds more than max entries, including
// when max is under ten (a tenth rounds down to zero).
func TestCacheBound(t *testing.T) {
	for _, max := range []int{1, 3, 9, 10, 25} {
		c := newCache(max)
		for i := range 5 * max {
			c.put("t"+strconv.Itoa(i), nil)
			if n := c.len(); n > max {
				t.Fatalf("max %d: %d entries after %d puts", max, n, i+1)
			}
		}
		if _, ok := c.get("t" + strconv.Itoa(5*max-1)); !ok {
			t.Fatalf("max %d: last entry missing", max)
		}
	}
}
