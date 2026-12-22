package main

import "testing"

// TestPlacementClusterFile: a cell named like -placement-root is refused
// when it shares the directory's cluster, including the default one (the
// first cell's cluster file when -placement-cluster-file is empty).
func TestPlacementClusterFile(t *testing.T) {
	two := []cellSpec{{"placement", "/etc/a.cluster"}, {"c2", "/etc/b.cluster"}}
	cases := []struct {
		name     string
		specs    []cellSpec
		flagFile string
		want     string // "" when refused
	}{
		{"default directory cluster, same root", two, "", ""},
		{"explicit directory cluster, same root", two, "/etc/a.cluster", ""},
		{"directory on another cluster", two, "/etc/g.cluster", "/etc/g.cluster"},
		{"other root name", []cellSpec{{"c1", "/etc/a.cluster"}}, "", "/etc/a.cluster"},
		{"second cell on the default cluster", []cellSpec{{"c1", ""}, {"placement", ""}}, "", ""},
	}
	for _, c := range cases {
		got, err := placementClusterFile(c.specs, "placement", c.flagFile)
		if c.want == "" {
			if err == nil {
				t.Errorf("%s: accepted (directory on %q), want refusal", c.name, got)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("%s: %q, %v; want %q", c.name, got, err, c.want)
		}
	}
}
