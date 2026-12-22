package obs_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/obs"
)

// TestAdminNoCmdline: /debug/pprof/cmdline would hand out os.Args, and so
// any secret passed as a flag (-s3-secret-key), to whoever reaches the
// unauthenticated admin listener. It answers 404 without them; the other
// pprof endpoints stay.
func TestAdminNoCmdline(t *testing.T) {
	hs := httptest.NewServer(obs.New(obs.Config{}).Handler(nil))
	defer hs.Close()
	get := func(path string) (int, string) {
		resp, err := http.Get(hs.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	for _, p := range []string{"/debug/pprof/cmdline", "/debug/pprof/cmdline?x=1", "/debug/pprof/cmdline/"} {
		st, b := get(p)
		if st != http.StatusNotFound {
			t.Errorf("%s: %d, want 404", p, st)
		}
		if strings.Contains(b, os.Args[0]) {
			t.Errorf("%s: the body holds the command line: %q", p, b)
		}
	}
	for _, p := range []string{"/debug/pprof/", "/debug/pprof/heap?debug=1", "/debug/pprof/goroutine?debug=1", "/debug/pprof/symbol", "/healthz", "/readyz", "/metrics"} {
		if st, _ := get(p); st != http.StatusOK {
			t.Errorf("%s: %d, want 200", p, st)
		}
	}
}
