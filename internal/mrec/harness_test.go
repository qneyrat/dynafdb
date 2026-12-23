package mrec_test

import (
	"os/exec"
	"strings"
	"testing"
)

// TestHarness runs the end-to-end checker test/mrec (go run) against a
// group of three regions of this process: its signed mrec-dump and audit
// calls go through the regions' verify, and it must find writes to
// verify, convergence and LWW (exit status 0).
func TestHarness(t *testing.T) {
	if testing.Short() {
		t.Skip("builds test/mrec")
	}
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go command")
	}
	g := newGroup(t, opts{}, regionNames...)
	var urls []string
	for _, n := range regionNames {
		urls = append(urls, g.regions[n].url)
	}
	cmd := exec.Command(gobin, "run", "../../test/mrec", "-urls", strings.Join(urls, ","), "-regions", strings.Join(regionNames, ","),
		"-secret", string(secret), "-duration", "3s", "-writers", "2", "-keys", "50", "-table", "harness")
	out, err := cmd.CombinedOutput()
	t.Logf("test/mrec:\n%s", out)
	if err != nil {
		t.Fatalf("test/mrec: %v", err)
	}
	for _, w := range []string{"converged", "LWW:"} {
		if !strings.Contains(string(out), w) {
			t.Fatalf("test/mrec output has no %q", w)
		}
	}
}
