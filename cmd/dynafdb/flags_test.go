package main

import (
	"flag"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// TestAdminListenDefaultLoopback: the admin listener (unauthenticated,
// pprof) listens on loopback unless -admin-listen says otherwise.
func TestAdminListenDefaultLoopback(t *testing.T) {
	f := flag.Lookup("admin-listen")
	if f == nil {
		t.Fatal("no -admin-listen flag")
	}
	host, port, err := net.SplitHostPort(f.DefValue)
	if err != nil {
		t.Fatalf("default %q: %v", f.DefValue, err)
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		t.Errorf("default -admin-listen %q: not a loopback address", f.DefValue)
	}
	if port != "9100" {
		t.Errorf("default -admin-listen port %q, want 9100", port)
	}
}

// TestS3Credentials: the S3 secret comes from the flag (kept), a file or
// the environment, never needs to be on the command line, and a lone key
// is refused.
func TestS3Credentials(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "secret")
	if err := os.WriteFile(file, []byte("from-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	empty := filepath.Join(dir, "empty")
	if err := os.WriteFile(empty, []byte(" \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	both := env(map[string]string{envS3AccessKey: "AK-env", envS3SecretKey: "SK-env"})
	none := env(nil)
	for _, c := range []struct {
		name                  string
		ak, sk, file          string
		getenv                func(string) string
		wantAK, wantSK, wantE string
	}{
		{name: "none: AWS chain", getenv: none},
		{name: "flags", ak: "AK", sk: "SK", getenv: both, wantAK: "AK", wantSK: "SK"},
		{name: "file over env", ak: "AK", file: file, getenv: both, wantAK: "AK", wantSK: "from-file"},
		{name: "env", getenv: both, wantAK: "AK-env", wantSK: "SK-env"},
		{name: "access flag, secret env", ak: "AK", getenv: env(map[string]string{envS3SecretKey: "SK-env"}), wantAK: "AK", wantSK: "SK-env"},
		{name: "flag and file", ak: "AK", sk: "SK", file: file, getenv: none, wantE: "exclusive"},
		{name: "missing file", ak: "AK", file: filepath.Join(dir, "nope"), getenv: none, wantE: "-s3-secret-key-file"},
		{name: "empty file", ak: "AK", file: empty, getenv: none, wantE: "empty"},
		{name: "secret without key", file: file, getenv: none, wantE: "both"},
		{name: "key without secret", ak: "AK", getenv: none, wantE: "both"},
	} {
		ak, sk, err := s3Credentials(c.ak, c.sk, c.file, c.getenv)
		if c.wantE != "" {
			if err == nil || !strings.Contains(err.Error(), c.wantE) {
				t.Errorf("%s: err %v, want %q", c.name, err, c.wantE)
			}
			continue
		}
		if err != nil || ak != c.wantAK || sk != c.wantSK {
			t.Errorf("%s: %q %q %v, want %q %q", c.name, ak, sk, err, c.wantAK, c.wantSK)
		}
	}
}

// TestHTTPTimeouts: the API server has read, write and idle timeouts; the
// write timeout stays above the longest legitimate request (body read plus
// the retry budgets of the router and the cell).
func TestHTTPTimeouts(t *testing.T) {
	hs := apiServer(":0", nil)
	if hs.ReadHeaderTimeout <= 0 || hs.ReadTimeout <= 0 || hs.WriteTimeout <= 0 || hs.IdleTimeout <= 0 {
		t.Errorf("API server timeouts: header %v read %v write %v idle %v", hs.ReadHeaderTimeout, hs.ReadTimeout, hs.WriteTimeout, hs.IdleTimeout)
	}
	if as := adminServer(nil); as.ReadTimeout <= 0 || as.IdleTimeout <= 0 || as.WriteTimeout != 0 {
		t.Errorf("admin server timeouts: read %v write %v (pprof profiles need none) idle %v", as.ReadTimeout, as.WriteTimeout, as.IdleTimeout)
	}
	for _, c := range []struct {
		write, read, budget time.Duration
		explicit            bool
		want                time.Duration
		err                 bool
	}{
		{write: 2 * time.Minute, read: time.Minute, budget: 10 * time.Second, want: 2 * time.Minute},
		{write: 2 * time.Minute, read: time.Minute, budget: time.Minute, want: 4 * time.Minute},
		{write: 2 * time.Minute, read: time.Minute, budget: time.Minute, explicit: true, err: true},
		{write: 0, read: time.Minute, budget: time.Minute, explicit: true, want: 0},
		{write: 5 * time.Minute, read: time.Minute, budget: time.Minute, explicit: true, want: 5 * time.Minute},
	} {
		got, err := writeTimeout(c.write, c.read, c.budget, c.explicit)
		if (err != nil) != c.err || got != c.want {
			t.Errorf("writeTimeout(%v, %v, %v, %v) = %v, %v; want %v, err %v", c.write, c.read, c.budget, c.explicit, got, err, c.want, c.err)
		}
	}
	old := httpFlags.idle
	defer func() { httpFlags.idle = old }()
	httpFlags.idle = 0
	if d := idleTimeout(); d >= 0 {
		t.Errorf("-http-idle-timeout 0: IdleTimeout %v, want negative (no limit, not ReadTimeout)", d)
	}
}

// TestCutMargin: the PITR cut margin covers the retry budget, the last
// transaction attempt and the clock skew. Left at its default it is
// raised; set explicitly below that, startup fails.
func TestCutMargin(t *testing.T) {
	if f := cutMarginFloor(10 * time.Second); f != 20*time.Second {
		t.Errorf("floor of a 10s budget: %v, want 20s", f)
	}
	if def, err := cutMargin(time.Minute, 10*time.Second, false); err != nil || def != time.Minute {
		t.Errorf("defaults (1m margin, 10s budget): %v, %v; want 1m", def, err)
	}
	for _, c := range []struct {
		margin, budget time.Duration
		explicit       bool
		want           time.Duration
		err            bool
	}{
		{margin: time.Minute, budget: 10 * time.Second, explicit: true, want: time.Minute},
		{margin: time.Minute, budget: time.Minute, want: 70 * time.Second},
		{margin: time.Minute, budget: time.Minute, explicit: true, err: true},
		{margin: 30 * time.Second, budget: 25 * time.Second, explicit: true, err: true},
		{margin: 35 * time.Second, budget: 25 * time.Second, explicit: true, want: 35 * time.Second},
		{margin: 2 * time.Minute, budget: time.Minute, explicit: true, want: 2 * time.Minute},
		{margin: 0, budget: 10 * time.Second, explicit: true, err: true},
	} {
		got, err := cutMargin(c.margin, c.budget, c.explicit)
		if (err != nil) != c.err || got != c.want {
			t.Errorf("cutMargin(%v, %v, %v) = %v, %v; want %v, err %v", c.margin, c.budget, c.explicit, got, err, c.want, c.err)
		}
	}
	if f := flag.Lookup("backup-cut-margin"); f == nil || f.DefValue != "1m0s" {
		t.Errorf("-backup-cut-margin default: %v", f)
	}
}

// TestLatestLag: LatestRestorableDateTime stays at least the cut margin
// behind now. Left at its default below the margin (a retry budget above
// 4m50s raises the margin past 5 min), the lag is raised; set explicitly
// below it (test scenarios: 3s), it is kept and reported.
func TestLatestLag(t *testing.T) {
	for _, c := range []struct {
		lag, margin time.Duration
		explicit    bool
		want        time.Duration
		short       bool
	}{
		{lag: 5 * time.Minute, margin: time.Minute, want: 5 * time.Minute},
		{lag: 5 * time.Minute, margin: time.Minute, explicit: true, want: 5 * time.Minute},
		{lag: time.Minute, margin: time.Minute, explicit: true, want: time.Minute},
		{lag: 5 * time.Minute, margin: cutMarginFloor(5 * time.Minute), want: cutMarginFloor(5 * time.Minute)},
		{lag: 3 * time.Second, margin: time.Minute, explicit: true, want: 3 * time.Second, short: true},
		{lag: 3 * time.Second, margin: time.Minute, want: time.Minute},
	} {
		got, short := latestLag(c.lag, c.margin, c.explicit)
		if got != c.want || short != c.short {
			t.Errorf("latestLag(%v, %v, %v) = %v, %v; want %v, %v", c.lag, c.margin, c.explicit, got, short, c.want, c.short)
		}
	}
	m, err := cutMargin(time.Minute, 5*time.Minute, false)
	if err != nil {
		t.Fatal(err)
	}
	if lag, _ := latestLag(5*time.Minute, m, false); lag < m {
		t.Errorf("defaults with a 5m retry budget: lag %v below margin %v", lag, m)
	}
	if f := flag.Lookup("backup-latest-lag"); f == nil || f.DefValue != "5m0s" {
		t.Errorf("-backup-latest-lag default: %v", f)
	}
}

// TestResolveBackupFlags: startup applies both rules. With a 5m retry
// budget and both flags left at their defaults, the margin is raised to
// the floor and the lag (5m) to the margin.
func TestResolveBackupFlags(t *testing.T) {
	oldFlags, oldBudget := backupFlags, fdbx.DefaultRetryBudget
	t.Cleanup(func() { backupFlags, fdbx.DefaultRetryBudget = oldFlags, oldBudget })
	for _, name := range []string{"backup-cut-margin", "backup-latest-lag"} {
		if flagSet(name) {
			t.Fatalf("-%s set on the test's command line", name)
		}
	}
	fdbx.DefaultRetryBudget = 5 * time.Minute
	backupFlags.cutMargin, backupFlags.latestLag = time.Minute, 5*time.Minute
	if err := resolveBackupFlags(slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	want := cutMarginFloor(5 * time.Minute)
	if backupFlags.cutMargin != want || backupFlags.latestLag != want {
		t.Errorf("5m retry budget, defaults: margin %v, lag %v; want both %v", backupFlags.cutMargin, backupFlags.latestLag, want)
	}
	if c := backupConfig(); c.CutMargin != want || c.LatestLag != want {
		t.Errorf("backupConfig: margin %v, lag %v; want both %v", c.CutMargin, c.LatestLag, want)
	}
}

// TestBackupReadPinLease: -backup-read-pin-lease reaches backup.Config
// (default: the package's).
func TestBackupReadPinLease(t *testing.T) {
	f := flag.Lookup("backup-read-pin-lease")
	if f == nil || f.DefValue != backup.DefaultReadPinLease.String() {
		t.Fatalf("-backup-read-pin-lease: %v", f)
	}
	old := backupFlags
	t.Cleanup(func() { backupFlags = old })
	backupFlags.readPinLease = 42 * time.Second
	if c := backupConfig(); c.ReadPinLease != 42*time.Second {
		t.Errorf("backupConfig().ReadPinLease = %v, want 42s", c.ReadPinLease)
	}
}
