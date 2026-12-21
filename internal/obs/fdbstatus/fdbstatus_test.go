package fdbstatus

import (
	"os"
	"testing"
)

func TestParseFixture(t *testing.T) {
	raw, err := os.ReadFile("testdata/status-7.4.8.json")
	if err != nil {
		t.Fatal(err)
	}
	s, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	checks := []struct {
		name      string
		got, want any
	}{
		{"available", s.Available, true},
		{"healthy", s.Healthy, true},
		{"quorum", s.QuorumReachable, true},
		{"coordinators", s.Coordinators, 1},
		{"coordinators reachable", s.CoordinatorsReachable, 1},
		{"partial", s.Partial, false},
		{"processes", s.Processes, 3},
		{"machines", s.Machines, 1},
		{"degraded", s.DegradedProcesses, 0},
		{"recovery", s.RecoveryState, "fully_recovered"},
		{"generations", s.ActiveGenerations, 1},
		{"limited by", s.LimitedBy, "workload"},
		{"redundancy", s.RedundancyMode, "single"},
		{"engine", s.StorageEngine, "ssd-2"},
		{"bytes read hz", s.BytesReadHz, 4382.8},
		{"reads hz", s.ReadsHz, 8.7992},
		{"kv size", s.KVSizeBytes, int64(6455973)},
		{"disk used", s.DiskUsedBytes, int64(569975328)},
		{"disk free min", s.DiskFreeBytesMin, int64(540545785856)},
		{"probe commit", s.ProbeCommit, 0.0015761899999999999},
		{"data state", s.DataState, "healthy"},
		{"fault tolerance", s.FaultToleranceData, 0},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
	if s.DiskFreeRatioMin <= 0.9 || s.DiskFreeRatioMin > 1 {
		t.Errorf("disk free ratio = %v", s.DiskFreeRatioMin)
	}
	if len(s.Messages) != 0 {
		t.Errorf("messages = %v", s.Messages)
	}
}

// A client that cannot reach the cluster gets only the client section:
// the document read from \xff\xff/status/json after 2 s with a cluster file
// naming a dead coordinator (7.4.8 client).
func TestParsePartial(t *testing.T) {
	raw := []byte(`{"client":{"cluster_file":{"path":"/tmp/bad.cluster","up_to_date":true},"coordinators":{"coordinators":[{"address":"127.0.0.1:1","reachable":false}],"quorum_reachable":false},"database_status":{"available":false,"healthy":false},"messages":[{"description":"Unable to reach a quorum of coordinators.","name":"quorum_not_reachable"}],"timestamp":1797877140},"cluster":{"layers":{"_valid":false}}}`)
	s, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if !s.Partial || s.Available || s.QuorumReachable || s.Coordinators != 1 || s.CoordinatorsReachable != 0 {
		t.Errorf("summary = %+v", s)
	}
	if len(s.Messages) != 1 || s.Messages[0] != "quorum_not_reachable" {
		t.Errorf("messages = %v", s.Messages)
	}
	if _, err := Parse([]byte("{")); err == nil {
		t.Error("bad JSON accepted")
	}
}
