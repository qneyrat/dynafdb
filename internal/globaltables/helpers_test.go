package globaltables_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/server"
)

const account = "123456789012"

var secret = []byte("0123456789abcdef-test-secret")

// region is one region of a test group: its own cell, the shared
// multi-region cell, a front behind an httptest server.
type region struct {
	name     string
	url      string
	svc      *globaltables.Service
	front    *globaltables.Front
	cat      *catalog.Catalog // regional cell
	strong   *catalog.Catalog // multi-region cell (nil without)
	srv      *server.Server
	strongSv *server.Server
}

type group struct {
	t       *testing.T
	regions map[string]*region
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// newGroup builds the regions names[i] in one process on the shared test
// cluster: each its own cell (a subdirectory of the test root), all the
// same multi-region cell when strong (with witness "us-east-2"), job
// runners and fronts running until the test ends.
func newGroup(t *testing.T, strong bool, names ...string) *group {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	db := fdbtest.Open(t)
	g := &group{t: t, regions: map[string]*region{}}
	// URLs first: the peers need them.
	mux := map[string]*switchHandler{}
	for _, n := range names {
		h := &switchHandler{}
		hs := httptest.NewServer(h)
		t.Cleanup(hs.Close)
		mux[n] = h
		g.regions[n] = &region{name: n, url: hs.URL}
	}
	var strongDB *fdbx.DB
	if strong {
		var err error
		if strongDB, err = fdbx.OpenRoot(ctx, db.FDB, append(append([]string(nil), db.Path...), "mrsc")); err != nil {
			t.Fatal(err)
		}
	}
	var runners []*jobs.Runner
	for _, n := range names {
		r := g.regions[n]
		peers := map[string]string{}
		for _, m := range names {
			if m != n {
				peers[m] = g.regions[m].url
			}
		}
		cfg := globaltables.Config{Region: n, Account: account, Peers: peers, Secret: secret, Logger: quiet(),
			RefreshEvery: 200 * time.Millisecond, StepWait: 20 * time.Millisecond}
		if strong {
			regs := append([]string(nil), names...)
			if len(regs) > 2 {
				regs = regs[:2]
			}
			cfg.MRSC = &globaltables.MRSCConfig{Cell: "mrsc", Regions: regs, Witness: "us-east-2"}
		}
		svc, err := globaltables.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		r.svc = svc
		cdb, err := fdbx.OpenRoot(ctx, db.FDB, append(append([]string(nil), db.Path...), n))
		if err != nil {
			t.Fatal(err)
		}
		r.srv, r.cat, runners = stack(t, ctx, cdb, n, &globaltables.Binding{Service: svc, Role: globaltables.Regional}, runners)
		var sd globaltables.Dispatcher
		if strong {
			r.strongSv, r.strong, runners = stack(t, ctx, strongDB, n, &globaltables.Binding{Service: svc, Role: globaltables.Strong}, runners)
			sd = r.strongSv
		}
		auth, _ := server.NewAuthenticator(server.AuthNone, nil, "")
		r.front = globaltables.NewFront(globaltables.FrontConfig{Service: svc, Regional: r.srv, Strong: sd, Targets: r.srv.Proto.Targets(), Auth: auth, Logger: quiet()})
		mux[n].h = r.front
		go r.front.Run(ctx)
	}
	for _, rn := range runners {
		go func(rn *jobs.Runner) { _ = rn.Run(ctx) }(rn)
	}
	t.Cleanup(cancel)
	return g
}

func stack(t *testing.T, ctx context.Context, db *fdbx.DB, region string, b *globaltables.Binding, runners []*jobs.Runner) (*server.Server, *catalog.Catalog, []*jobs.Runner) {
	t.Helper()
	cat, err := catalog.New(ctx, db, catalog.Config{Region: region, Account: account})
	if err != nil {
		t.Fatal(err)
	}
	q, err := jobs.NewQueue(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	cat.Jobs = q
	reg := jobs.NewRegistry()
	srv, err := server.New(server.Config{Logger: quiet(), Jobs: reg, GlobalTables: b}, cat, engine.New(cat))
	if err != nil {
		t.Fatal(err)
	}
	return srv, cat, append(runners, &jobs.Runner{Queue: q, Registry: reg, Poll: 20 * time.Millisecond, Logger: quiet()})
}

type switchHandler struct{ h http.Handler }

func (s *switchHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.h == nil {
		http.Error(w, "starting", http.StatusServiceUnavailable)
		return
	}
	s.h.ServeHTTP(w, r)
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

func (r resp) msg() string {
	if m, ok := r.Body["message"].(string); ok {
		return m
	}
	m, _ := r.Body["Message"].(string)
	return m
}

// call sends op with body (a JSON string or a value) to a region.
func call(t *testing.T, url, op string, body any) resp {
	t.Helper()
	r, err := try(url, op, body)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// try is call without the test (for goroutines).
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
	hr, err := http.DefaultClient.Do(req)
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
	return call(g.t, g.regions[region].url, op, body)
}

// ok fails the test unless r is a 200.
func ok(t *testing.T, r resp) resp {
	t.Helper()
	if r.Status != http.StatusOK {
		t.Fatalf("status %d: %s", r.Status, r.Raw)
	}
	return r
}

// wantErr checks an error answer.
func wantErr(t *testing.T, r resp, typ, msg string) {
	t.Helper()
	if r.Status != http.StatusBadRequest || r.errType() != typ || (msg != "" && r.msg() != msg) {
		t.Fatalf("got %d %s %q, want %s %q", r.Status, r.errType(), r.msg(), typ, msg)
	}
}

func path(m map[string]any, keys ...string) any {
	var cur any = m
	for _, k := range keys {
		mm, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = mm[k]
	}
	return cur
}

func createTable(t *testing.T, url, name string, extra map[string]any) {
	t.Helper()
	in := map[string]any{"TableName": name, "BillingMode": "PAY_PER_REQUEST",
		"AttributeDefinitions": []any{map[string]any{"AttributeName": "pk", "AttributeType": "S"}},
		"KeySchema":            []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}}}
	for k, v := range extra {
		in[k] = v
	}
	ok(t, call(t, url, "CreateTable", in))
}

// eventually polls f until it reports true (10 s).
func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(30 * time.Millisecond)
	}
}

func describe(t *testing.T, url, name string) map[string]any {
	t.Helper()
	r := ok(t, call(t, url, "DescribeTable", map[string]any{"TableName": name}))
	m, _ := r.Body["Table"].(map[string]any)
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
