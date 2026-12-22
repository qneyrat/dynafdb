package multiregion

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// needLab skips the test unless MR_LAB asks for it: "1" runs the tests of
// level 1 (read locality, primary DC failover and switchback), "all" runs
// every experiment.
func needLab(t *testing.T, level string) {
	t.Helper()
	v := os.Getenv("MR_LAB")
	switch {
	case v == "all":
	case v == "1" && level == "1":
	case v == "":
		t.Skip("multi-region lab: set MR_LAB=1 (or all), see doc.go")
	default:
		t.Skipf("multi-region lab: MR_LAB=%s does not include this test (level %s)", v, level)
	}
}

// lab is one throwaway cluster started by scripts/dev-mr.
type lab struct {
	t       *testing.T
	script  string
	cfPath  string
	connStr string
	mode    string

	mu      sync.Mutex
	clients []fdb.Database
}

func devmrPath(t *testing.T) string {
	t.Helper()
	p, err := filepath.Abs("../../scripts/dev-mr")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p); err != nil {
		t.Fatalf("dev-mr: %v", err)
	}
	return p
}

// startLab starts a fresh cluster in the given mode (mr, nosat, single) and
// stops it at the end of the test, unless MR_LAB_KEEP=1.
func startLab(t *testing.T, mode string) *lab {
	t.Helper()
	if err := fdbx.SelectAPIVersion(); err != nil {
		t.Fatal(err)
	}
	l := &lab{t: t, script: devmrPath(t), mode: mode}
	t0 := time.Now()
	args := []string{"start", "-mode", mode}
	for _, o := range []struct{ env, flag string }{
		{"MR_SAT_CLASS", "-sat-class"}, {"MR_STORAGE_CLASS", "-storage-class"}, {"MR_KNOBS", "-knobs"},
	} {
		if v := os.Getenv(o.env); v != "" {
			args = append(args, o.flag, v)
		}
	}
	out := l.run(args...)
	t.Logf("dev-mr start -mode %s: %.0f s\n%s", mode, time.Since(t0).Seconds(), strings.TrimSpace(out))
	env := strings.TrimSpace(l.run("env"))
	l.cfPath = strings.TrimPrefix(env, "MR_CLUSTER_FILE=")
	// Never the shared cluster: an empty path would open the default one.
	if l.cfPath == "" || l.cfPath == "/etc/foundationdb/fdb.cluster" || !strings.HasPrefix(l.cfPath, "/tmp/") {
		t.Fatalf("lab cluster file %q is not a private one", l.cfPath)
	}
	b, err := os.ReadFile(l.cfPath)
	if err != nil {
		t.Fatal(err)
	}
	l.connStr = strings.TrimSpace(string(b))
	t.Cleanup(func() {
		l.mu.Lock()
		for _, c := range l.clients {
			c.Close()
		}
		l.mu.Unlock()
		if os.Getenv("MR_LAB_KEEP") == "1" {
			t.Logf("MR_LAB_KEEP=1: cluster left running (%s)", l.cfPath)
			return
		}
		l.run("stop")
	})
	return l
}

// run executes scripts/dev-mr (inside the container it acts directly).
func (l *lab) run(args ...string) string {
	l.t.Helper()
	cmd := exec.Command("sh", append([]string{l.script}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		l.t.Fatalf("dev-mr %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

// client opens a separate database handle with the given datacenter_id
// ("" = none). fdb.OpenDatabase caches handles by cluster file path, and
// datacenter_id is a database option: two "DC" clients in one process need
// two handles, hence OpenWithConnectionString.
func (l *lab) client(dc string) fdb.Database {
	l.t.Helper()
	db, err := fdb.OpenWithConnectionString(l.connStr)
	if err != nil {
		l.t.Fatal(err)
	}
	if dc != "" {
		if err := db.Options().SetDatacenterId(dc); err != nil {
			l.t.Fatal(err)
		}
	}
	l.mu.Lock()
	l.clients = append(l.clients, db)
	l.mu.Unlock()
	return db
}

// statusDoc is the part of status json the lab reads.
type statusDoc struct {
	Client struct {
		DatabaseStatus struct {
			Available bool `json:"available"`
		} `json:"database_status"`
	} `json:"client"`
	Cluster struct {
		ActivePrimaryDC string `json:"active_primary_dc"`
		Generation      int64  `json:"generation"`
		DatacenterLag   struct {
			Seconds  float64 `json:"seconds"`
			Versions int64   `json:"versions"`
		} `json:"datacenter_lag"`
		RecoveryState struct {
			Name string `json:"name"`
		} `json:"recovery_state"`
		Data struct {
			State struct {
				Name string `json:"name"`
			} `json:"state"`
			MovingData struct {
				InFlightBytes int64 `json:"in_flight_bytes"`
				InQueueBytes  int64 `json:"in_queue_bytes"`
			} `json:"moving_data"`
		} `json:"data"`
		Configuration struct {
			UsableRegions int             `json:"usable_regions"`
			Regions       json.RawMessage `json:"regions"`
		} `json:"configuration"`
		LatencyProbe map[string]any `json:"latency_probe"`
		Processes    map[string]struct {
			Address  string            `json:"address"`
			Locality map[string]string `json:"locality"`
			Roles    []struct {
				Role         string `json:"role"`
				TotalQueries struct {
					Counter int64 `json:"counter"`
				} `json:"total_queries"`
				DataVersion int64 `json:"data_version"`
			} `json:"roles"`
		} `json:"processes"`
	} `json:"cluster"`
}

// status reads \xff\xff/status/json through the client (timeout ms).
func status(db fdb.Database, timeoutMs int64) (*statusDoc, error) {
	tr, err := db.CreateTransaction()
	if err != nil {
		return nil, err
	}
	defer tr.Cancel()
	if err := tr.Options().SetTimeout(timeoutMs); err != nil {
		return nil, err
	}
	b, err := tr.Get(fdb.Key("\xff\xff/status/json")).Get()
	if err != nil {
		return nil, err
	}
	var s statusDoc
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// storageQueries sums total_queries of the storage roles per dcid.
func (s *statusDoc) storageQueries() map[string]int64 {
	m := map[string]int64{}
	for _, p := range s.Cluster.Processes {
		for _, r := range p.Roles {
			if r.Role == "storage" {
				m[p.Locality["dcid"]] += r.TotalQueries.Counter
			}
		}
	}
	return m
}

// roleDCs lists the dcids hosting a role.
func (s *statusDoc) roleDCs(role string) []string {
	set := map[string]bool{}
	for _, p := range s.Cluster.Processes {
		for _, r := range p.Roles {
			if r.Role == role {
				set[p.Locality["dcid"]] = true
			}
		}
	}
	var out []string
	for dc := range set {
		out = append(out, dc)
	}
	sort.Strings(out)
	return out
}

// errCode is the FDB error code of err, 0 if not an fdb.Error.
func errCode(err error) int {
	var fe fdb.Error
	if errors.As(err, &fe) {
		return fe.Code
	}
	return 0
}

// maybeCommitted tells whether a failed commit may still have been applied
// (same rule as fdbx: everything but a conflict).
func maybeCommitted(code int) bool {
	switch code {
	case 1021, 1039, 1031, 1037:
		return true
	}
	return false
}

// percentiles of durations, in milliseconds.
type dist struct {
	N                       int
	P50, P90, P99, Max, Avg float64
}

func summarize(ds []time.Duration) dist {
	if len(ds) == 0 {
		return dist{}
	}
	s := append([]time.Duration(nil), ds...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	q := func(p float64) float64 { return ms(s[int(p*float64(len(s)-1))]) }
	var sum time.Duration
	for _, d := range s {
		sum += d
	}
	return dist{N: len(s), P50: q(0.5), P90: q(0.9), P99: q(0.99), Max: ms(s[len(s)-1]), Avg: ms(sum / time.Duration(len(s)))}
}

func (d dist) String() string {
	return fmt.Sprintf("n=%d p50=%.2fms p90=%.2fms p99=%.2fms max=%.2fms avg=%.2fms", d.N, d.P50, d.P90, d.P99, d.Max, d.Avg)
}

// waitStatus polls status until cond holds or the timeout passes; it returns
// the time it took (or -1). With a coordinator down, one status json takes
// about 3.6 s (measured), so this time is coarse: the writer's
// acknowledgments time a failover better.
func waitStatus(db fdb.Database, timeout time.Duration, cond func(*statusDoc) bool) (time.Duration, *statusDoc) {
	t0 := time.Now()
	for time.Since(t0) < timeout {
		if s, err := status(db, 10000); err == nil && cond(s) {
			return time.Since(t0), s
		}
		time.Sleep(250 * time.Millisecond)
	}
	return -1, nil
}
