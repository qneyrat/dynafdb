package differential

import (
	"encoding/json"
	"os"
	"testing"
)

// TestDumpEpisode writes the ops of episode DIFF_DUMP_SEED (as
// TestDifferential generates them) to DIFF_DUMP as JSON [target, body]
// pairs, with ops before DIFF_DUMP_UPTO only. For debugging a report.
func TestDumpEpisode(t *testing.T) {
	path := os.Getenv("DIFF_DUMP")
	if path == "" {
		t.Skip("DIFF_DUMP not set")
	}
	g := NewGen(int64(envInt("DIFF_DUMP_SEED", 1)))
	ops := g.Episode(envInt("DIFF_EPISODE", 100))
	if n := envInt("DIFF_DUMP_UPTO", len(ops)); n < len(ops) {
		ops = ops[:n+1]
	}
	raw, _ := json.MarshalIndent(ops, "", " ")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}
