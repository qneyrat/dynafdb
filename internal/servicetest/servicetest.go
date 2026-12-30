// Package servicetest holds, for the golden tests that replay answers
// recorded from DynamoDB Local, the answers dynafdb gives instead because the
// real service was measured to answer otherwise (decision D13). Test code
// only.
//
// Local's recording is never edited. A case answered otherwise has an entry in
// testdata/service/<golden>/<area>.json, next to the recording: the case's
// key, our answer and why. There is one file per area of work, so that
// several people can add entries without touching the same file. An entry that
// matches no case, or that repeats Local's answer, fails the test.
//
// To add entries, check each new answer against the ExtendDB suite, then
// record the cases that differ:
//
//	DYNAFDB_SERVICE_RECORD=query DYNAFDB_SERVICE_WHY="Select usage has a prefix on Query" \
//	  scripts/dgo test -run TestReadOracle ./internal/engine/
//
// and read the diff: every entry is a claim about the service.
package servicetest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

// Answer is an error's type and message; the zero Answer is a success.
type Answer struct {
	Type    string `json:"type,omitempty"`
	Message string `json:"message,omitempty"`
}

func (a Answer) String() string {
	if a == (Answer{}) {
		return "success"
	}
	return fmt.Sprintf("%s %q", a.Type, a.Message)
}

// entry is one case of an override file.
type entry struct {
	Case string `json:"case"`
	Answer
	Why string `json:"why"`

	used bool
}

// Overrides are the entries of one golden file.
type Overrides struct {
	t       testing.TB
	dir     string
	entries map[string]*entry
	record  string // area being recorded, "" when not recording
	why     string
	added   []*entry
}

// Load reads the overrides of a golden file ("oracle_read") and checks them
// when the test ends.
func Load(t testing.TB, golden string) *Overrides {
	t.Helper()
	o := &Overrides{t: t, dir: filepath.Join("testdata", "service", golden), entries: map[string]*entry{},
		record: os.Getenv("DYNAFDB_SERVICE_RECORD"), why: os.Getenv("DYNAFDB_SERVICE_WHY")}
	if o.record != "" && o.why == "" {
		t.Fatal("DYNAFDB_SERVICE_RECORD needs DYNAFDB_SERVICE_WHY, the reason of the differences")
	}
	files, err := filepath.Glob(filepath.Join(o.dir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		for _, e := range read(t, f) {
			if e.Why == "" {
				t.Errorf("%s: case %q has no reason", f, e.Case)
			}
			if o.entries[e.Case] != nil {
				t.Errorf("%s: case %q has two entries", f, e.Case)
			}
			o.entries[e.Case] = e
		}
	}
	t.Cleanup(o.finish)
	return o
}

// Check compares our answer to a case with the expected one: the entry's if
// there is one, else Local's. done is false when the answer is Local's: the
// caller then compares the rest of the response. Otherwise the comparison is
// over and diff, when not empty, is the failure.
func (o *Overrides) Check(key string, local, got Answer) (diff string, done bool) {
	if e := o.entries[key]; e != nil {
		e.used = true
		switch {
		case e.Answer == local:
			return fmt.Sprintf(" the entry in %s repeats DynamoDB Local's answer, remove it", o.dir), true
		case got != e.Answer:
			return fmt.Sprintf(" got %s\nwant %s\n     (%s; Local: %s)", got, e.Answer, e.Why, local), true
		}
		return "", true
	}
	if got == local {
		return "", false
	}
	if o.record != "" {
		o.added = append(o.added, &entry{Case: key, Answer: got, Why: o.why})
		return "", true
	}
	return fmt.Sprintf(" got %s\nwant %s", got, local), true
}

func (o *Overrides) finish() {
	if o.t.Failed() || o.t.Skipped() {
		return
	}
	for k, e := range o.entries {
		if !e.used {
			o.t.Errorf("%s: no case %q", o.dir, k)
		}
	}
	if len(o.added) == 0 {
		return
	}
	file := filepath.Join(o.dir, o.record+".json")
	all := append(read(o.t, file), o.added...)
	sort.SliceStable(all, func(i, j int) bool { return all[i].Case < all[j].Case })
	var b bytes.Buffer
	b.WriteString("[\n")
	for i, e := range all {
		var line bytes.Buffer
		enc := json.NewEncoder(&line)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(e); err != nil {
			o.t.Fatal(err)
		}
		b.WriteString("  ")
		b.Write(bytes.TrimSpace(line.Bytes()))
		if i < len(all)-1 {
			b.WriteByte(',')
		}
		b.WriteByte('\n')
	}
	b.WriteString("]\n")
	if err := os.MkdirAll(o.dir, 0o755); err != nil {
		o.t.Fatal(err)
	}
	if err := os.WriteFile(file, b.Bytes(), 0o644); err != nil {
		o.t.Fatal(err)
	}
	o.t.Logf("recorded %d entries in %s", len(o.added), file)
}

func read(t testing.TB, file string) []*entry {
	raw, err := os.ReadFile(file)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var es []*entry
	if err := json.Unmarshal(raw, &es); err != nil {
		t.Fatalf("%s: %v", file, err)
	}
	return es
}
