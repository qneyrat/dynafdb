package obs_test

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/obs"
)

// With FDB unreachable, the status document still comes back (client
// section only, after ~2 s): the poller reports the database unavailable
// instead of dropping the series, so DynafdbFDBUnavailable fires.
func TestCellPollerFDBUnreachable(t *testing.T) {
	if err := fdbx.SelectAPIVersion(); err != nil {
		t.Fatal(err)
	}
	cf := filepath.Join(t.TempDir(), "bad.cluster")
	if err := os.WriteFile(cf, []byte("bad:bad@127.0.0.1:1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	bad, err := fdb.OpenDatabase(cf)
	if err != nil {
		t.Fatal(err)
	}
	o := obs.New(obs.Config{})
	p := o.WatchCell(obs.CellConfig{DB: &fdbx.DB{FDB: bad}})
	start := time.Now()
	p.Poll(context.Background())
	t.Logf("poll took %v", time.Since(start).Round(time.Millisecond))
	as := httptest.NewServer(o.Handler(nil))
	defer as.Close()
	e := &env{t: t, admin: as.URL}
	m := e.scrape()
	want := map[string]float64{
		`dynafdb_fdb_status_up`:                                    1,
		`dynafdb_fdb_database_available`:                           0,
		`dynafdb_fdb_database_healthy`:                             0,
		`dynafdb_fdb_coordinators_quorum_reachable`:                0,
		`dynafdb_fdb_coordinators{reachable="false"}`:              1,
		`dynafdb_fdb_status_messages{name="quorum_not_reachable"}`: 1,
	}
	for k, v := range want {
		if got, ok := m[k]; !ok || got != v {
			t.Errorf("%s = %v (present %v), want %v", k, got, ok, v)
		}
	}
	for k := range m {
		if strings.HasPrefix(k, "dynafdb_fdb_processes") || strings.HasPrefix(k, "dynafdb_fdb_recovery_state") {
			t.Errorf("cluster series without a cluster section: %s", k)
		}
	}
}
