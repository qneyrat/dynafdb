package mrec_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/mrec"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/types"
)

const account = "123456789012"

var secret = []byte("0123456789abcdef-test-secret")

var regionNames = []string{"us-east-1", "eu-west-1", "ap-northeast-1"}

func quiet() *slog.Logger {
	if os.Getenv("MREC_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// skewClock is a physical clock offset from the real one (settable).
type skewClock struct {
	off   atomic.Int64
	fixed atomic.Int64 // Unix ns of a frozen clock (0: running)
}

func (c *skewClock) now() time.Time {
	if f := c.fixed.Load(); f != 0 {
		return time.Unix(0, f)
	}
	return time.Now().Add(time.Duration(c.off.Load()))
}

func (c *skewClock) freeze(t time.Time) { c.fixed.Store(t.UnixNano()) }

func (c *skewClock) set(d time.Duration) { c.off.Store(int64(d)) }

// pod is one dynafdb process of a region: its server stack on the
// region's cell, its replicator and its job runner.
type pod struct {
	rep    *mrec.Replicator
	srv    *server.Server
	cat    *catalog.Catalog
	cancel context.CancelFunc // stops the replicator's supervisor
	done   chan struct{}
	url    string // this pod's own DynamoDB endpoint (pods after the first)
}

// region of a test group.
type region struct {
	name  string
	url   string
	clock *skewClock
	db    *fdbx.DB
	svc   *globaltables.Service
	pods  []*pod
	sw    *switchHandler
}

func (r *region) rep() *mrec.Replicator { return r.pods[0].rep }
func (r *region) cat() *catalog.Catalog { return r.pods[0].cat }

type group struct {
	t       *testing.T
	ctx     context.Context
	regions map[string]*region
	names   []string
}

type opts struct {
	pods    int
	horizon time.Duration
	gcEvery time.Duration
	ttl     time.Duration // TTL sweep period
	// backfillItems is the page size of a backfill (default 256).
	backfillItems int
	// createTimeout fails a replica creation whose region does not answer
	// (globaltables.Config.CreateTimeout, default 10 min).
	createTimeout time.Duration
}

// clusterFor returns the cluster file of region i: MREC_TEST_CLUSTERS
// lists one per region (three single-process clusters: scripts/dev-mrec);
// without it every region is a cell of the shared test cluster.
func clusterFor(i int) string {
	cs := strings.Split(os.Getenv("MREC_TEST_CLUSTERS"), ",")
	if i < len(cs) {
		return strings.TrimSpace(cs[i])
	}
	return ""
}

// newGroup builds the regions in one process: each its own cell (and
// cluster with MREC_TEST_CLUSTERS), with opts.pods server stacks and
// replicators per region (default 1), fronts behind httptest servers.
func newGroup(t *testing.T, o opts, names ...string) *group {
	t.Helper()
	if o.pods == 0 {
		o.pods = 1
	}
	ctx, cancel := context.WithCancel(context.Background())
	g := &group{t: t, ctx: ctx, regions: map[string]*region{}, names: names}
	for _, n := range names {
		h := &switchHandler{}
		hs := httptest.NewServer(h)
		t.Cleanup(hs.Close)
		g.regions[n] = &region{name: n, url: hs.URL, sw: h, clock: &skewClock{}}
	}
	var runners []*jobs.Runner
	for i, n := range names {
		r := g.regions[n]
		if f := clusterFor(i); f != "" {
			r.db = fdbtest.OpenCluster(t, f)
		} else {
			base := fdbtest.Open(t)
			db, err := fdbx.OpenRoot(ctx, base.FDB, append(append([]string(nil), base.Path...), n))
			if err != nil {
				t.Fatal(err)
			}
			r.db = db
		}
		peers := map[string]string{}
		for _, m := range names {
			if m != n {
				peers[m] = g.regions[m].url
			}
		}
		var reps []*mrec.Replicator
		for p := 0; p < o.pods; p++ {
			reps = append(reps, mrec.New(mrec.Config{Logger: quiet(), Now: r.clock.now, Lease: 2 * time.Second, ScanEvery: 100 * time.Millisecond,
				TombstoneHorizon: o.horizon, GCEvery: o.gcEvery, Audit: true, CallTimeout: 5 * time.Second, BackfillItems: o.backfillItems}))
		}
		cfg := globaltables.Config{Region: n, Account: account, Peers: peers, Secret: secret, Logger: quiet(),
			RefreshEvery: 200 * time.Millisecond, StepWait: 20 * time.Millisecond, Replicator: reps[0], CreateTimeout: o.createTimeout}
		svc, err := globaltables.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		r.svc = svc
		for p := 0; p < o.pods; p++ {
			psvc := svc
			if p > 0 {
				// Another process of the region: its own Service (same
				// configuration) bound to its own replicator.
				c := cfg
				c.Replicator = reps[p]
				if psvc, err = globaltables.New(c); err != nil {
					t.Fatal(err)
				}
			}
			cat, err := catalog.New(ctx, r.db, catalog.Config{Region: n, Account: account})
			if err != nil {
				t.Fatal(err)
			}
			q, err := jobs.NewQueue(ctx, r.db)
			if err != nil {
				t.Fatal(err)
			}
			cat.Jobs = q
			reg := jobs.NewRegistry()
			ttl := o.ttl
			if ttl == 0 {
				ttl = time.Hour
			}
			srv, err := server.New(server.Config{Logger: quiet(), Jobs: reg, TTLSweepEvery: ttl, GlobalTables: &globaltables.Binding{Service: psvc, Role: globaltables.Regional}}, cat, engine.New(cat))
			if err != nil {
				t.Fatal(err)
			}
			runners = append(runners, &jobs.Runner{Queue: q, Registry: reg, Poll: 20 * time.Millisecond, Logger: quiet()})
			pd := &pod{rep: reps[p], srv: srv, cat: cat}
			r.pods = append(r.pods, pd)
			if p > 0 {
				hs := httptest.NewServer(srv)
				t.Cleanup(hs.Close)
				pd.url = hs.URL
			}
			if p == 0 {
				auth, _ := server.NewAuthenticator(server.AuthNone, nil, "")
				f := globaltables.NewFront(globaltables.FrontConfig{Service: svc, Regional: srv, Targets: srv.Proto.Targets(), Auth: auth, Logger: quiet()})
				r.sw.set(f)
				go f.Run(ctx)
			}
			g.startPod(pd)
		}
	}
	for _, rn := range runners {
		go func(rn *jobs.Runner) { _ = rn.Run(ctx) }(rn)
	}
	t.Cleanup(func() {
		cancel()
		for _, r := range g.regions {
			for _, p := range r.pods {
				<-p.done
			}
		}
	})
	return g
}

// startPod runs the replicator's supervisor of a pod.
func (g *group) startPod(p *pod) {
	ctx, cancel := context.WithCancel(g.ctx)
	p.cancel, p.done = cancel, make(chan struct{})
	go func() { defer close(p.done); _ = p.rep.Run(ctx) }()
}

// stopPod stops a pod's supervisor and its links (a crash: its leases
// stay until they expire).
func (g *group) stopPod(p *pod) {
	p.cancel()
	<-p.done
}

type switchHandler struct {
	mu   sync.Mutex
	h    http.Handler
	down bool // internal API unreachable (partition)
}

func (s *switchHandler) set(h http.Handler) { s.mu.Lock(); s.h = h; s.mu.Unlock() }

func (s *switchHandler) setDown(d bool) { s.mu.Lock(); s.down = d; s.mu.Unlock() }

func (s *switchHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	h, down := s.h, s.down
	s.mu.Unlock()
	if h == nil || (down && strings.HasPrefix(r.URL.Path, globaltables.PathPrefix)) {
		http.Error(w, "unreachable", http.StatusServiceUnavailable)
		return
	}
	h.ServeHTTP(w, r)
}

// resp is a decoded DynamoDB answer.
type resp struct {
	Status int
	Body   map[string]any
	Raw    string
}

func (r resp) errType() string {
	t, _ := r.Body["__type"].(string)
	if i := strings.LastIndexByte(t, '#'); i >= 0 {
		t = t[i+1:]
	}
	return t
}

var httpc = &http.Client{Timeout: 30 * time.Second}

// try sends op with body (a JSON string or a value) to url.
func try(url, op string, body any) (resp, error) {
	var b []byte
	switch v := body.(type) {
	case string:
		b = []byte(v)
	default:
		var err error
		if b, err = json.Marshal(v); err != nil {
			return resp{}, err
		}
	}
	target := "DynamoDB_20120810." + op
	if strings.HasPrefix(op, "Streams.") {
		target = "DynamoDBStreams_20120810." + strings.TrimPrefix(op, "Streams.")
	}
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", target)
	hr, err := httpc.Do(req)
	if err != nil {
		return resp{}, err
	}
	defer hr.Body.Close()
	raw, _ := io.ReadAll(hr.Body)
	out := resp{Status: hr.StatusCode, Raw: string(raw)}
	_ = json.Unmarshal(raw, &out.Body)
	return out, nil
}

func (g *group) call(region, op string, body any) resp {
	g.t.Helper()
	r, err := try(g.regions[region].url, op, body)
	if err != nil {
		g.t.Fatal(err)
	}
	return r
}

func (g *group) ok(region, op string, body any) resp {
	g.t.Helper()
	r := g.call(region, op, body)
	if r.Status != http.StatusOK {
		g.t.Fatalf("%s %s: status %d: %s", region, op, r.Status, r.Raw)
	}
	return r
}

// eventually polls f until it reports true (within d).
func eventually(t *testing.T, d time.Duration, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func path(m map[string]any, ks ...string) any {
	var cur any = m
	for _, k := range ks {
		mm, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = mm[k]
	}
	return cur
}

func (g *group) describe(region, table string) map[string]any {
	g.t.Helper()
	m, _ := g.ok(region, "DescribeTable", map[string]any{"TableName": table}).Body["Table"].(map[string]any)
	return m
}

func replicaStatuses(d map[string]any) map[string]string {
	out := map[string]string{}
	rs, _ := d["Replicas"].([]any)
	for _, x := range rs {
		m := x.(map[string]any)
		out[m["RegionName"].(string)], _ = m["ReplicaStatus"].(string)
	}
	return out
}

// createTable creates table in region (pk S, sk N when withSort; extra
// members merged).
func (g *group) createTable(region, table string, extra map[string]any) {
	g.t.Helper()
	in := map[string]any{"TableName": table, "BillingMode": "PAY_PER_REQUEST",
		"AttributeDefinitions": []any{map[string]any{"AttributeName": "pk", "AttributeType": "S"}},
		"KeySchema":            []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}}}
	for k, v := range extra {
		in[k] = v
	}
	g.ok(region, "CreateTable", in)
}

// addReplicas makes table (in region from) global with replicas in the
// regions to, and waits until every replica is ACTIVE everywhere.
func (g *group) addReplicas(from, table string, to ...string) {
	g.t.Helper()
	var ups []any
	for _, r := range to {
		ups = append(ups, map[string]any{"Create": map[string]any{"RegionName": r}})
	}
	g.ok(from, "UpdateTable", map[string]any{"TableName": table, "ReplicaUpdates": ups})
	g.waitActive(table, append([]string{from}, to...)...)
}

// waitActive waits until, in each region of rs, the table is ACTIVE with
// every replica of rs ACTIVE.
func (g *group) waitActive(table string, rs ...string) {
	g.t.Helper()
	eventually(g.t, 60*time.Second, "replicas ACTIVE", func() bool {
		for _, r := range rs {
			d := g.describe(r, table)
			if d["TableStatus"] != "ACTIVE" {
				return false
			}
			st := replicaStatuses(d)
			for _, x := range rs {
				if st[x] != "ACTIVE" {
					return false
				}
			}
		}
		return true
	})
}

// state is a region's view of a table: item suffix -> (stamp, image).
type state map[string]mrec.ItemVersion

func (g *group) dump(region, table string) state {
	g.t.Helper()
	d, err := g.regions[region].rep().Dump(g.ctx, table)
	if err != nil {
		g.t.Fatal(err)
	}
	return d
}

// diff describes how two states differ ("" when equal: same live items,
// same images, same stamps; tombstones compared too).
func diff(a, b state) string {
	var out []string
	keys := map[string]bool{}
	for k := range a {
		keys[k] = true
	}
	for k := range b {
		keys[k] = true
	}
	for k := range keys {
		x, okx := a[k]
		y, oky := b[k]
		switch {
		case !okx || !oky:
			if okx && x.Item == nil || oky && y.Item == nil {
				// a tombstone on one side only: a deleted item never
				// replicated anywhere else is absent there
				if (okx && x.Item != nil) || (oky && y.Item != nil) {
					out = append(out, fmt.Sprintf("%x: present on one side only", k))
				}
				continue
			}
			out = append(out, fmt.Sprintf("%x: present on one side only", k))
		case !x.Stamp.Same(y.Stamp) || x.Stamp.Deleted != y.Stamp.Deleted:
			out = append(out, fmt.Sprintf("%x: stamps %+v / %+v", k, x.Stamp, y.Stamp))
		case !types.EqualItems(x.Item, y.Item):
			out = append(out, fmt.Sprintf("%x: items differ", k))
		}
	}
	sort.Strings(out)
	if len(out) > 5 {
		out = append(out[:5], fmt.Sprintf("... %d differences", len(out)))
	}
	return strings.Join(out, "; ")
}

// converge waits until every region has the same state of table.
func (g *group) converge(table string, d time.Duration) state {
	g.t.Helper()
	var last string
	var ref state
	deadline := time.Now().Add(d)
	for {
		ref = g.dump(g.names[0], table)
		last = ""
		for _, r := range g.names[1:] {
			if df := diff(ref, g.dump(r, table)); df != "" {
				last = r + ": " + df
				break
			}
		}
		if last == "" {
			return ref
		}
		if time.Now().After(deadline) {
			g.t.Fatalf("no convergence after %s: %s", d, last)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// checkLWW verifies that the converged state ref holds, for each item,
// the write of greatest stamp among every write recorded in every region
// (Config.Audit): its image, or nothing when it is a deletion.
func (g *group) checkLWW(table string, ref state) {
	g.t.Helper()
	best := map[string]mrec.AuditRecord{}
	n := 0
	for _, r := range g.names {
		recs, err := g.regions[r].rep().ReadAudit(g.ctx, table)
		if err != nil {
			g.t.Fatal(err)
		}
		for _, rec := range recs {
			n++
			if b, ok := best[rec.Suffix]; !ok || b.Stamp.Less(rec.Stamp) {
				best[rec.Suffix] = rec
			}
		}
	}
	bad := 0
	for k, w := range best {
		got, ok := ref[k]
		switch {
		case w.Stamp.Deleted:
			if ok && got.Item != nil {
				bad++
				g.t.Errorf("%x: deleted by %+v, still present with %+v", k, w.Stamp, got.Stamp)
			}
		case !ok || got.Item == nil:
			bad++
			g.t.Errorf("%x: last write %+v, absent", k, w.Stamp)
		case !got.Stamp.Same(w.Stamp) || !types.EqualItems(got.Item, w.Item):
			bad++
			g.t.Errorf("%x: last write %+v, kept %+v", k, w.Stamp, got.Stamp)
		}
		if bad > 10 {
			g.t.Fatal("too many differences")
		}
	}
	for k, got := range ref {
		if _, ok := best[k]; !ok && got.Item != nil && got.Stamp.HLC != 0 {
			g.t.Errorf("%x: item %+v written by no recorded write", k, got.Stamp)
		}
	}
	g.t.Logf("LWW check: %d writes recorded, %d keys", n, len(best))
}
