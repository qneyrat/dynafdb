package differential

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

type divClass struct {
	Sig      string
	Count    int
	Seed     int64
	Index    int
	Example  Result
	prefix   []*Op
	Minimal  []*Op
	Replays  int
	Explicit []Diff
}

// TestDifferential sends random sequences of operations to DynamoDB Local
// and to an in-process dynafdb and compares the normalized answers.
//
//	DIFF_OPS      total number of ops (default 600; the full run uses 20000)
//	DIFF_SEED     base seed (default 1); episode i uses seed DIFF_SEED+i
//	DIFF_EPISODE  ops per episode (default 100)
//	DIFF_PAR      episodes run at once (default 4)
//	DIFF_MIN      divergence classes to minimize (default 12)
//	DIFF_REPORT   file the JSON report is written to
//	DIFF_SHARDS   stream shards per generation on our side (default 1;
//	              records are compared per item key, so any count works)
//
// The test fails on any difference that no rule of known.go explains.
func TestDifferential(t *testing.T) {
	oracle := oracleSide(t)
	srv := newServer(t, serverOpts{Shards: envInt("DIFF_SHARDS", 1), TTLSweepEvery: time.Second, SplitThreshold: -1})
	total := envInt("DIFF_OPS", 600)
	per := envInt("DIFF_EPISODE", 100)
	seed := int64(envInt("DIFF_SEED", 1))
	par := envInt("DIFF_PAR", 4)
	run := fmt.Sprintf("dfx%x", time.Now().UnixNano()%0xffffffff)
	ctx := context.Background()

	var mu sync.Mutex
	classes := map[string]*divClass{}
	explained := map[string]int{}
	aborted := map[string]int{}
	ops, diverging := 0, 0
	episodes := (total + per - 1) / per
	jobs := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < par; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ep := range jobs {
				s := seed + int64(ep)
				g := NewGen(s)
				seq := g.Episode(per)
				names := NewNames(fmt.Sprintf("%s_e%d", run, ep), Slots, g.Tokens()+1)
				Episode(ctx, oracle, srv.Side, seq, names, func(r Result) {
					sigs, why := Unexplained(r)
					mu.Lock()
					defer mu.Unlock()
					ops++
					if r.Abort != "" {
						aborted[r.Abort]++
					}
					if ops%500 == 0 {
						t.Logf("%d ops, %d diverging, %d classes", ops, diverging, len(classes))
					}
					for _, w := range why {
						explained[w]++
					}
					if len(sigs) > 0 {
						diverging++
					}
					for _, sig := range sigs {
						c := classes[sig]
						if c == nil {
							c = &divClass{Sig: sig, Seed: s, Index: r.Index, Example: r, prefix: seq[:r.Index+1]}
							classes[sig] = c
						}
						c.Count++
					}
				})
			}
		}()
	}
	for ep := 0; ep < episodes; ep++ {
		jobs <- ep
	}
	close(jobs)
	wg.Wait()

	list := make([]*divClass, 0, len(classes))
	for _, c := range classes {
		list = append(list, c)
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].Count != list[j].Count {
			return list[i].Count > list[j].Count
		}
		return list[i].Sig < list[j].Sig
	})
	report := func() {
		var b strings.Builder
		fmt.Fprintf(&b, "%d ops in %d episodes, %d with unexplained differences, %d classes\n", ops, episodes, diverging, len(list))
		for why, n := range aborted {
			fmt.Fprintf(&b, "  episodes aborted (%d): %s\n", n, why)
		}
		var reasons []string
		for r := range explained {
			reasons = append(reasons, r)
		}
		sort.Strings(reasons)
		for _, r := range reasons {
			fmt.Fprintf(&b, "  known (%d): %s\n", explained[r], r)
		}
		for _, c := range list {
			fmt.Fprintf(&b, "\n== %s  (x%d, first: seed %d op %d)\n", c.Sig, c.Count, c.Seed, c.Index)
			for _, d := range c.Example.Diffs {
				if Signature(c.Example, d) == c.Sig {
					fmt.Fprintf(&b, "   %s\n", d)
					break
				}
			}
			if c.Minimal != nil {
				fmt.Fprintf(&b, "   minimized to %d ops (%d replays):\n%s", len(c.Minimal), c.Replays, FormatOps(c.Minimal))
			} else {
				fmt.Fprintf(&b, "   op: %s\n", c.Example.Op)
			}
		}
		t.Log("\n" + b.String())
		if p := os.Getenv("DIFF_REPORT"); p != "" {
			type out struct {
				Sig     string `json:"sig"`
				Count   int    `json:"count"`
				Seed    int64  `json:"seed"`
				Index   int    `json:"index"`
				Op      *Op    `json:"op"`
				Oracle  any    `json:"oracle"`
				Ours    any    `json:"ours"`
				Diffs   []Diff `json:"diffs"`
				Minimal []*Op  `json:"minimal,omitempty"`
			}
			var l []out
			for _, c := range list {
				l = append(l, out{c.Sig, c.Count, c.Seed, c.Index, c.Example.Op, c.Example.Oracle, c.Example.Ours, c.Example.Diffs, c.Minimal})
			}
			raw, _ := json.MarshalIndent(map[string]any{"ops": ops, "episodes": episodes, "aborted": aborted, "diverging": diverging, "known": explained, "classes": l, "text": b.String()}, "", " ")
			if err := os.WriteFile(p, raw, 0o644); err != nil {
				t.Error(err)
			}
		}
	}
	report()
	m := &Minimizer{Oracle: oracle, Ours: srv.Side, Prefix: run, Budget: envInt("DIFF_BUDGET", 40)}
	nmin := envInt("DIFF_MIN", 12)
	minEnd := time.Now().Add(time.Duration(envInt("DIFF_MIN_SECONDS", 300)) * time.Second)
	for i, c := range list {
		if i >= nmin || time.Now().After(minEnd) {
			break
		}
		c.Minimal, c.Replays = m.Minimize(ctx, c.prefix, c.Sig)
	}
	if nmin > 0 && len(list) > 0 {
		report()
	}
	if len(list) > 0 {
		t.Errorf("%d unexplained divergence classes", len(list))
	}
}

// TestRegressions replays the minimized sequences of the divergences fixed
// so far (testdata/regressions.json) on both sides: none may show an
// unexplained difference.
func TestRegressions(t *testing.T) {
	oracle := oracleSide(t)
	srv := newServer(t, serverOpts{Shards: 1, TTLSweepEvery: time.Second, SplitThreshold: -1})
	raw, err := os.ReadFile("testdata/regressions.json")
	if err != nil {
		t.Fatal(err)
	}
	var regs []struct {
		Name string `json:"name"`
		Ops  []*Op  `json:"ops"`
	}
	if err := json.Unmarshal(raw, &regs); err != nil {
		t.Fatal(err)
	}
	run := fmt.Sprintf("dfr%x", time.Now().UnixNano()%0xffffffff)
	for i, reg := range regs {
		names := NewNames(fmt.Sprintf("%s_r%d", run, i), Slots, 4)
		Episode(context.Background(), oracle, srv.Side, reg.Ops, names, func(r Result) {
			if sigs, _ := Unexplained(r); len(sigs) > 0 {
				t.Errorf("%s: op %d %s:", reg.Name, r.Index, r.Op)
				for _, d := range r.Diffs {
					if Known(r, d) == "" {
						t.Errorf("    %s", d)
					}
				}
			}
			if r.Abort != "" {
				t.Logf("%s: aborted: %s", reg.Name, r.Abort)
			}
		})
	}
}
