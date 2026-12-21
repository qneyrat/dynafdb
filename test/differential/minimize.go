package differential

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
)

// Signature identifies a class of divergence: operation, generic path and
// error types of both sides.
func Signature(r Result, d Diff) string {
	ea, eb := errType(r.Oracle), errType(r.Ours)
	sig := r.Op.Kind + ":" + r.Op.Target + "|" + GenericPath(d.Path)
	if ea != "" || eb != "" {
		sig += "|" + ea + "/" + eb
	}
	return sig
}

func errType(v any) string {
	m, _ := v.(map[string]any)
	if f, ok := m["failed"]; ok { // composite: the page or round that failed
		m, _ = f.(map[string]any)
	}
	if u, ok := m["UpdateTable"]; ok {
		m, _ = u.(map[string]any)
	}
	s, _ := m["error"].(string)
	return s
}

// Unexplained returns the signatures of the differences of r that no known
// rule explains, and the reasons of the explained ones.
func Unexplained(r Result) (sigs []string, explained []string) {
	seen := map[string]bool{}
	for _, d := range r.Diffs {
		if reason := Known(r, d); reason != "" {
			explained = append(explained, reason)
			continue
		}
		s := Signature(r, d)
		if !seen[s] {
			seen[s] = true
			sigs = append(sigs, s)
		}
	}
	sort.Strings(sigs)
	return sigs, explained
}

// Minimizer replays subsequences of an episode on fresh tables to find a
// small sequence that still shows a divergence (ddmin).
type Minimizer struct {
	Oracle, Ours *Side
	// Prefix makes the table names of each replay unique.
	Prefix string
	// Budget is the maximum number of replays per divergence.
	Budget int
	n      atomic.Int64
}

func (m *Minimizer) names() *Names {
	return NewNames(fmt.Sprintf("%s_m%d", m.Prefix, m.n.Add(1)), Slots, 256)
}

// reproduces replays ops and reports whether the last op shows sig.
func (m *Minimizer) reproduces(ctx context.Context, ops []*Op, sig string) bool {
	found := false
	Episode(ctx, m.Oracle, m.Ours, ops, m.names(), func(r Result) {
		if r.Index != len(ops)-1 {
			return
		}
		sigs, _ := Unexplained(r)
		for _, s := range sigs {
			if s == sig {
				found = true
			}
		}
	})
	return found
}

// Minimize returns a short subsequence of ops (whose last op showed sig)
// that still shows sig, or ops itself when nothing smaller does within the
// budget. Pinned ops (CreateTable) and the last op are always kept.
func (m *Minimizer) Minimize(ctx context.Context, ops []*Op, sig string) (out []*Op, replays int) {
	last := ops[len(ops)-1]
	var pinned, free []int
	for i := range ops[:len(ops)-1] {
		if ops[i].Pinned {
			pinned = append(pinned, i)
		} else {
			free = append(free, i)
		}
	}
	build := func(keep []int) []*Op {
		idx := append(append([]int{}, pinned...), keep...)
		sort.Ints(idx)
		out := make([]*Op, 0, len(idx)+1)
		for _, i := range idx {
			out = append(out, ops[i])
		}
		return append(out, last)
	}
	test := func(keep []int) bool {
		if replays >= m.Budget {
			return false
		}
		replays++
		return m.reproduces(ctx, build(keep), sig)
	}
	// Most divergences need no history at all.
	if test(nil) {
		return build(nil), replays
	}
	cur := free
	n := 2
	for len(cur) >= 2 && replays < m.Budget {
		chunk := (len(cur) + n - 1) / n
		reduced := false
		for start := 0; start < len(cur); start += chunk {
			end := min(start+chunk, len(cur))
			complement := append(append([]int{}, cur[:start]...), cur[end:]...)
			if test(complement) {
				cur = complement
				n = max(n-1, 2)
				reduced = true
				break
			}
		}
		if !reduced {
			if n >= len(cur) {
				break
			}
			n = min(n*2, len(cur))
		}
	}
	if len(cur) == 1 && test(nil) {
		cur = nil
	}
	return build(cur), replays
}

// FormatOps prints a sequence with the placeholders left in place.
func FormatOps(ops []*Op) string {
	var b strings.Builder
	for i, op := range ops {
		fmt.Fprintf(&b, "  %2d. %s\n", i+1, op)
	}
	return b.String()
}
