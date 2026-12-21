package main

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Operations, as YCSB names them (rmw = READ-MODIFY-WRITE: a GetItem then
// an UpdateItem, timed together), plus put (PutItem over existing keys,
// GSI write cost) and add (UpdateItem ADD on hot keys).
const (
	opRead = iota
	opUpdate
	opInsert
	opScan
	opRMW
	opPut
	opAdd
	numOps
)

var opNames = [numOps]string{"read", "update", "insert", "scan", "rmw", "put", "add"}

// Mix is a workload: the proportion of each operation and the key
// distribution.
type Mix struct {
	P    [numOps]float64
	Dist string // zipfian, uniform, latest, hot
	Desc string
}

// Workloads are YCSB's core workloads A-F (workloads/workloada..f, same
// proportions and distributions), W (PutItem over existing keys: write
// path and GSI cost) and H (UpdateItem ADD on -hot-keys keys).
var Workloads = map[string]Mix{
	"A": {P: [numOps]float64{opRead: .5, opUpdate: .5}, Dist: "zipfian", Desc: "50% read, 50% update"},
	"B": {P: [numOps]float64{opRead: .95, opUpdate: .05}, Dist: "zipfian", Desc: "95% read, 5% update"},
	"C": {P: [numOps]float64{opRead: 1}, Dist: "zipfian", Desc: "100% read"},
	"D": {P: [numOps]float64{opRead: .95, opInsert: .05}, Dist: "latest", Desc: "95% read (latest), 5% insert"},
	"E": {P: [numOps]float64{opScan: .95, opInsert: .05}, Dist: "zipfian", Desc: "95% short scan (Query, 1-100 items), 5% insert"},
	"F": {P: [numOps]float64{opRead: .5, opRMW: .5}, Dist: "zipfian", Desc: "50% read, 50% read-modify-write"},
	"W": {P: [numOps]float64{opPut: 1}, Dist: "uniform", Desc: "100% PutItem over existing keys"},
	"H": {P: [numOps]float64{opAdd: 1}, Dist: "hot", Desc: "100% UpdateItem ADD on hot keys"},
}

// RunConfig configures a measured run.
type RunConfig struct {
	Workload  string
	Mix       Mix
	Clients   int
	Target    float64 // total ops/s, 0 = as fast as possible
	Warmup    time.Duration
	Duration  time.Duration
	Records   int64 // key space of zipfian/uniform reads
	NextID    int64 // first id of inserts
	HotKeys   int
	MaxScan   int
	FieldLen  int
	GSIAttrs  int
	Report    time.Duration
	Conns     []Client // one per client goroutine
	Progress  io.Writer
	DiskGuard func() error
}

// OpStats is the outcome of one operation type.
type OpStats struct {
	Count    uint64         `json:"count"`
	Errors   map[string]int `json:"errors,omitempty"`
	NotFound int            `json:"not_found,omitempty"`
	MeanUs   float64        `json:"mean_us"`
	P50Us    float64        `json:"p50_us"`
	P95Us    float64        `json:"p95_us"`
	P99Us    float64        `json:"p99_us"`
	P999Us   float64        `json:"p999_us"`
	MaxUs    float64        `json:"max_us"`
	hist     *Hist
}

// RunResult is a run's measurements.
type RunResult struct {
	Throughput float64             `json:"throughput_ops_s"` // successful ops/s
	Attempts   float64             `json:"attempts_ops_s"`   // including errors
	Ops        map[string]*OpStats `json:"ops"`
	Errors     map[string]int      `json:"errors,omitempty"`
	NextID     int64               `json:"next_id"`
	Seconds    float64             `json:"seconds"`
	Series     []float64           `json:"series_ops_s,omitempty"` // per report interval, warmup included
}

type worker struct {
	c        Client
	r        *rand.Rand
	h        [numOps]Hist
	errs     [numOps]map[string]int
	notFound [numOps]int
	scr      *Scrambled
	lat      *Latest
}

func (w *worker) fail(op int, err error) {
	if w.errs[op] == nil {
		w.errs[op] = map[string]int{}
	}
	w.errs[op][errKind(err)]++
}

// randStr is shared random alphanumeric text; field values are slices of
// it at random offsets (no allocation, no RNG cost per byte).
var randStr = func() string {
	const alpha = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	r := rand.New(rand.NewPCG(1, 2))
	b := make([]byte, 1<<16)
	for i := range b {
		b[i] = alpha[r.IntN(len(alpha))]
	}
	return string(b)
}()

func randField(r *rand.Rand, n int) string {
	off := r.IntN(len(randStr) - n)
	return randStr[off : off+n]
}

func makeItem(r *rand.Rand, id int64, fieldLen, gsiAttrs int) *Item {
	it := &Item{ID: id}
	for i := range it.Fields {
		it.Fields[i] = randField(r, fieldLen)
	}
	for i := 0; i < gsiAttrs; i++ {
		it.G = append(it.G, randField(r, 8))
	}
	return it
}

// Run runs cfg's clients and returns the measurements of the window after
// the warmup.
func Run(ctx context.Context, cfg RunConfig) (*RunResult, error) {
	mix := cfg.Mix
	var cum [numOps]float64
	acc := 0.0
	for i, p := range mix.P {
		acc += p
		cum[i] = acc
	}
	if acc < 0.999 || acc > 1.001 {
		return nil, fmt.Errorf("workload proportions sum to %v", acc)
	}
	var latestZeta float64
	if mix.Dist == "latest" {
		latestZeta = zeta(0, 0, cfg.NextID, zipfTheta) // once, shared
	}
	var next atomic.Int64 // next insert id
	next.Store(cfg.NextID)
	var done atomic.Int64 // ops finished, for the progress line

	start := time.Now()
	measureFrom := start.Add(cfg.Warmup)
	end := measureFrom.Add(cfg.Duration)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ws := make([]*worker, cfg.Clients)
	var wg sync.WaitGroup
	for i := range ws {
		w := &worker{c: cfg.Conns[i], r: rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(i)))}
		switch mix.Dist {
		case "zipfian":
			w.scr = NewScrambled(cfg.Records)
		case "latest":
			w.lat = NewLatest(cfg.NextID, latestZeta)
		}
		ws[i] = w
		var interval time.Duration
		if cfg.Target > 0 {
			interval = time.Duration(float64(time.Second) * float64(cfg.Clients) / cfg.Target)
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sched := start.Add(interval * time.Duration(i) / time.Duration(cfg.Clients))
			for ctx.Err() == nil {
				t0 := time.Now()
				if interval > 0 {
					if d := time.Until(sched); d > 0 {
						time.Sleep(d)
					}
					t0 = sched // latency from the intended start (no coordinated omission)
					sched = sched.Add(interval)
				}
				if t0.After(end) || time.Now().After(end) {
					return
				}
				u := w.r.Float64()
				op := 0
				for op < numOps-1 && u >= cum[op] {
					op++
				}
				err := w.do(ctx, op, &cfg, &next)
				now := time.Now()
				done.Add(1)
				if now.Before(measureFrom) || now.After(end) {
					continue
				}
				switch {
				case err == nil:
					w.h[op].Record(now.Sub(t0))
				case ctx.Err() == nil: // not the run being stopped
					w.fail(op, err)
				}
			}
		}(i)
	}

	var series []float64
	stopProgress := make(chan struct{})
	var pwg sync.WaitGroup
	if cfg.Report > 0 {
		pwg.Add(1)
		go func() {
			defer pwg.Done()
			t := time.NewTicker(cfg.Report)
			defer t.Stop()
			last := int64(0)
			for {
				select {
				case <-stopProgress:
					return
				case <-t.C:
					n := done.Load()
					rate := float64(n-last) / cfg.Report.Seconds()
					series = append(series, rate)
					last = n
					if cfg.Progress != nil {
						fmt.Fprintf(cfg.Progress, "  t=%5.0fs %9.0f ops/s\n", time.Since(start).Seconds(), rate)
					}
					if cfg.DiskGuard != nil {
						if err := cfg.DiskGuard(); err != nil {
							fmt.Fprintln(cfg.Progress, "  stopping:", err)
							cancel()
						}
					}
				}
			}
		}()
	}
	wg.Wait()
	close(stopProgress)
	pwg.Wait()
	if err := ctx.Err(); err != nil && cfg.DiskGuard != nil {
		if gerr := cfg.DiskGuard(); gerr != nil {
			return nil, gerr
		}
	}

	res := &RunResult{Ops: map[string]*OpStats{}, Errors: map[string]int{}, NextID: next.Load(), Seconds: cfg.Duration.Seconds(), Series: series}
	var total, attempts uint64
	for op := 0; op < numOps; op++ {
		h := &Hist{}
		st := &OpStats{Errors: map[string]int{}, hist: h}
		any := false
		for _, w := range ws {
			h.Merge(&w.h[op])
			for k, v := range w.errs[op] {
				st.Errors[k] += v
				res.Errors[k] += v
				any = true
			}
			st.NotFound += w.notFound[op]
		}
		if h.Count() == 0 && !any {
			continue
		}
		st.Count = h.Count()
		us := func(d time.Duration) float64 { return float64(d) / 1e3 }
		st.MeanUs, st.P50Us, st.P95Us = us(h.Mean()), us(h.Quantile(.5)), us(h.Quantile(.95))
		st.P99Us, st.P999Us, st.MaxUs = us(h.Quantile(.99)), us(h.Quantile(.999)), us(h.Max())
		if len(st.Errors) == 0 {
			st.Errors = nil
		}
		res.Ops[opNames[op]] = st
		total += st.Count
		attempts += st.Count
		for _, v := range st.Errors {
			attempts += uint64(v)
		}
	}
	if len(res.Errors) == 0 {
		res.Errors = nil
	}
	res.Throughput = float64(total) / cfg.Duration.Seconds()
	res.Attempts = float64(attempts) / cfg.Duration.Seconds()
	return res, nil
}

// do runs one operation.
func (w *worker) do(ctx context.Context, op int, cfg *RunConfig, next *atomic.Int64) error {
	key := func() int64 {
		switch cfg.Mix.Dist {
		case "zipfian":
			return w.scr.Next(w.r)
		case "latest":
			return w.lat.Next(w.r, next.Load())
		default:
			return w.r.Int64N(cfg.Records)
		}
	}
	var err error
	switch op {
	case opRead:
		var found bool
		found, err = w.c.Get(ctx, key())
		if err == nil && !found {
			w.notFound[op]++
		}
	case opUpdate:
		err = w.c.Update(ctx, key(), w.r.IntN(numFields), randField(w.r, cfg.FieldLen))
	case opInsert:
		id := next.Add(1) - 1
		err = w.c.Put(ctx, makeItem(w.r, id, cfg.FieldLen, cfg.GSIAttrs))
	case opScan:
		var n int
		n, err = w.c.Query(ctx, key(), 1+w.r.IntN(cfg.MaxScan))
		if err == nil && n == 0 {
			w.notFound[op]++
		}
	case opRMW:
		k := key()
		var found bool
		found, err = w.c.Get(ctx, k)
		if err == nil {
			if !found {
				w.notFound[op]++
			}
			err = w.c.Update(ctx, k, w.r.IntN(numFields), randField(w.r, cfg.FieldLen))
		}
	case opPut:
		err = w.c.Put(ctx, makeItem(w.r, key(), cfg.FieldLen, cfg.GSIAttrs))
	case opAdd:
		err = w.c.Add(ctx, "hot", w.r.Int64N(int64(cfg.HotKeys)))
	}
	return err
}

// printResult writes the human-readable table.
func printResult(out io.Writer, res *RunResult) {
	fmt.Fprintf(out, "throughput %.0f ops/s (attempts %.0f ops/s) over %.0f s\n", res.Throughput, res.Attempts, res.Seconds)
	fmt.Fprintf(out, "%-7s %10s %9s %9s %9s %9s %9s %9s %8s\n", "op", "count", "mean_ms", "p50_ms", "p95_ms", "p99_ms", "p999_ms", "max_ms", "errors")
	names := make([]string, 0, len(res.Ops))
	for k := range res.Ops {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		s := res.Ops[k]
		ne := 0
		for _, v := range s.Errors {
			ne += v
		}
		fmt.Fprintf(out, "%-7s %10d %9.2f %9.2f %9.2f %9.2f %9.2f %9.2f %8d\n", k, s.Count,
			s.MeanUs/1e3, s.P50Us/1e3, s.P95Us/1e3, s.P99Us/1e3, s.P999Us/1e3, s.MaxUs/1e3, ne)
		if s.NotFound > 0 {
			fmt.Fprintf(out, "        not found / empty: %d\n", s.NotFound)
		}
	}
	if len(res.Errors) > 0 {
		var ks []string
		for k := range res.Errors {
			ks = append(ks, k)
		}
		sort.Strings(ks)
		fmt.Fprintf(out, "errors: ")
		parts := make([]string, len(ks))
		for i, k := range ks {
			parts[i] = fmt.Sprintf("%s=%d", k, res.Errors[k])
		}
		fmt.Fprintln(out, strings.Join(parts, ", "))
	}
}
