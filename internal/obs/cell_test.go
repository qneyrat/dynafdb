package obs_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/obs"
)

// TestCellPoller reads the FDB status, the job queue and the TTL and
// stream backlogs of a real cell.
func TestCellPoller(t *testing.T) {
	e := newEnv(t, envOpts{})
	now := time.Now()

	createTable(e, "obs_ttl", "")
	e.must("UpdateTimeToLive", `{"TableName":"obs_ttl","TimeToLiveSpecification":{"AttributeName":"exp","Enabled":true}}`)
	for i, age := range []int{120, 30, -3600} { // two expired (2 min and 30 s ago), one in an hour
		e.must("PutItem", fmt.Sprintf(`{"TableName":"obs_ttl","Item":{"pk":{"S":"k%d"},"exp":{"N":"%d"}}}`, i, now.Unix()-int64(age)))
	}
	createTable(e, "obs_ttl_empty", "")
	e.must("UpdateTimeToLive", `{"TableName":"obs_ttl_empty","TimeToLiveSpecification":{"AttributeName":"exp","Enabled":true}}`)

	createTable(e, "obs_str", `,"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"}`)
	e.must("PutItem", `{"TableName":"obs_str","Item":{"pk":{"S":"a"}}}`)
	recordAt := time.Now()

	createTable(e, "obs_del", "")
	e.must("DeleteTable", `{"TableName":"obs_del"}`)

	time.Sleep(1100 * time.Millisecond)
	// Retention of one second: the record is ~0.1 s past it.
	p := e.o.WatchCell(obs.CellConfig{DB: e.db, Catalog: e.cat, Queue: e.queue, StreamRetention: time.Second})
	p.Poll(context.Background())
	m := e.scrape()

	if m[`dynafdb_fdb_status_up`] != 1 || m[`dynafdb_fdb_processes`] < 1 || m[`dynafdb_fdb_database_available`] != 1 {
		t.Errorf("status: up %v processes %v available %v", m[`dynafdb_fdb_status_up`], m[`dynafdb_fdb_processes`], m[`dynafdb_fdb_database_available`])
	}
	if m[`dynafdb_fdb_recovery_state{state="fully_recovered"}`] != 1 || m[`dynafdb_fdb_kv_size_bytes`] <= 0 {
		t.Errorf("recovery %v kv %v", m[`dynafdb_fdb_recovery_state{state="fully_recovered"}`], m[`dynafdb_fdb_kv_size_bytes`])
	}
	if _, ok := m[`dynafdb_fdb_ratekeeper_limited_by{priority="default",reason="workload"}`]; !ok {
		t.Error("no ratekeeper reason")
	}
	lag := m[`dynafdb_ttl_backlog_seconds{table="obs_ttl"}`]
	if want := time.Since(now).Seconds() + 120; lag < want-5 || lag > want+5 {
		t.Errorf("ttl backlog = %v, want ~%v", lag, want)
	}
	if v, ok := m[`dynafdb_ttl_backlog_seconds{table="obs_ttl_empty"}`]; !ok || v != 0 {
		t.Errorf("empty ttl table backlog = %v (present %v)", v, ok)
	}
	if _, ok := m[`dynafdb_ttl_backlog_seconds{table="obs_str"}`]; ok {
		t.Error("backlog for a table without TTL")
	}
	purge := m[`dynafdb_stream_purge_backlog_seconds{table="obs_str"}`]
	if want := time.Since(recordAt).Seconds() - 1; purge <= 0 || purge > want+2 {
		t.Errorf("purge backlog = %v, want ~%v", purge, want)
	}
	if v := m[`dynafdb_jobs{kind="catalog.drop-table",status="PENDING"}`]; v != 1 {
		t.Errorf("pending drop jobs = %v", v)
	}
	if v := m[`dynafdb_job_oldest_pending_age_seconds{kind="catalog.drop-table"}`]; v < 1 {
		t.Errorf("oldest pending age = %v", v)
	}

	// A worker runs the jobs (the drop, the TTL sweep): steps are counted,
	// the TTL backlog drops to zero, the drop job is DONE.
	r := &jobs.Runner{Queue: e.queue, Registry: e.reg, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	e.o.WatchRunner(r)
	if _, err := r.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	p.Poll(context.Background())
	m = e.scrape()
	if v := m[`dynafdb_job_steps_total{kind="catalog.drop-table",result="ok"}`]; v < 1 {
		t.Errorf("drop steps = %v", v)
	}
	if v := m[`dynafdb_job_steps_total{kind="ttl.sweep",result="ok"}`]; v < 64 {
		t.Errorf("sweep steps = %v (one task per bucket)", v)
	}
	if v := m[`dynafdb_job_step_duration_seconds_count{kind="ttl.sweep"}`]; v < 64 {
		t.Errorf("sweep step durations = %v", v)
	}
	if v := m[`dynafdb_jobs{kind="catalog.drop-table",status="DONE"}`]; v != 1 {
		t.Errorf("done drop jobs = %v", v)
	}
	if ts := m[`dynafdb_job_last_success_timestamp_seconds{kind="catalog.drop-table"}`]; ts < float64(now.Unix()) {
		t.Errorf("last success = %v", ts)
	}
	if v := m[`dynafdb_ttl_backlog_seconds{table="obs_ttl"}`]; v != 0 {
		t.Errorf("ttl backlog after the sweep = %v", v)
	}
	if v := m[`dynafdb_job_tasks_running`]; v != 0 {
		t.Errorf("running = %v", v)
	}
}
