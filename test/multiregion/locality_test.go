package multiregion

import (
	"encoding/binary"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

// readOnce runs one read transaction (GRV + Get) and returns the GRV and
// total durations and the error codes retried on the way.
func readOnce(db fdb.Database, key fdb.Key, readVersion int64) (grv, total time.Duration, val []byte, codes []int, err error) {
	t0 := time.Now()
	tr, err := db.CreateTransaction()
	if err != nil {
		return 0, 0, nil, nil, err
	}
	defer tr.Cancel()
	for {
		if readVersion > 0 {
			tr.SetReadVersion(readVersion)
		} else {
			if _, err = tr.GetReadVersion().Get(); err == nil && grv == 0 {
				grv = time.Since(t0)
			}
		}
		if err == nil {
			val, err = tr.Get(key).Get()
		}
		if err == nil {
			return grv, time.Since(t0), val, codes, nil
		}
		codes = append(codes, errCode(err))
		fe, ok := err.(fdb.Error)
		if !ok || len(codes) > 50 {
			return grv, time.Since(t0), nil, codes, err
		}
		if err2 := tr.OnError(fe).Get(); err2 != nil {
			return grv, time.Since(t0), nil, codes, err2
		}
	}
}

// commitWithVersion commits key=val and returns the duration and the
// committed version (manual loop: Transact does not expose the transaction
// after commit).
func commitWithVersion(db fdb.Database, key fdb.Key, val []byte) (time.Duration, int64, error) {
	t0 := time.Now()
	tr, err := db.CreateTransaction()
	if err != nil {
		return 0, 0, err
	}
	for {
		tr.Set(key, val)
		err = tr.Commit().Get()
		if err == nil {
			v, err := tr.GetCommittedVersion()
			return time.Since(t0), v, err
		}
		fe, ok := err.(fdb.Error)
		if !ok {
			return 0, 0, err
		}
		if err := tr.OnError(fe).Get(); err != nil {
			return 0, 0, err
		}
	}
}

func u64(i int) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(i))
	return b
}

// TestReadLocality is experiment (1): where GRVs and reads go for a client
// with datacenter_id dc1, dc2 or none, and whether a read from the remote
// region right after a write in the primary sees it.
func TestReadLocality(t *testing.T) {
	needLab(t, "1")
	l := startLab(t, "mr")
	c1, c2, cn := l.client("dc1"), l.client("dc2"), l.client("")

	const nkeys = 200
	if _, err := c1.Transact(func(tr fdb.Transaction) (any, error) {
		for i := 0; i < nkeys; i++ {
			tr.Set(fdb.Key(fmt.Sprintf("mrlab/loc/%03d", i)), []byte(strings.Repeat("v", 100)))
		}
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}

	s, err := status(c1, 5000)
	if err != nil {
		t.Fatal(err)
	}
	for _, role := range []string{"grv_proxy", "commit_proxy", "resolver", "master", "log", "router", "storage"} {
		t.Logf("role %-12s in %v", role, s.roleDCs(role))
	}
	if got := s.roleDCs("grv_proxy"); len(got) != 1 || got[0] != "dc1" {
		t.Errorf("GRV proxies in %v, want only dc1 (active region)", got)
	}

	// Storage counters come from the StorageMetrics event (every 5 s):
	// wait past one period before and after each batch.
	const nreads = 3000
	frac := map[string]float64{}
	for _, c := range []struct {
		name string
		db   fdb.Database
	}{{"none", cn}, {"dc1", c1}, {"dc2", c2}} {
		time.Sleep(6 * time.Second)
		before, err := status(c1, 5000)
		if err != nil {
			t.Fatal(err)
		}
		var grvs, totals []time.Duration
		retried := map[int]int{}
		for i := 0; i < nreads; i++ {
			g, tot, _, codes, err := readOnce(c.db, fdb.Key(fmt.Sprintf("mrlab/loc/%03d", i%nkeys)), 0)
			if err != nil {
				t.Fatalf("read from %s: %v", c.name, err)
			}
			for _, code := range codes {
				retried[code]++
			}
			grvs, totals = append(grvs, g), append(totals, tot)
		}
		time.Sleep(6 * time.Second)
		after, err := status(c1, 5000)
		if err != nil {
			t.Fatal(err)
		}
		b, a := before.storageQueries(), after.storageQueries()
		d1, d2 := a["dc1"]-b["dc1"], a["dc2"]-b["dc2"]
		frac[c.name] = float64(d2) / float64(d1+d2)
		t.Logf("client %-4s: %d reads; storage queries dc1 +%d, dc2 +%d (%.1f%% in dc2); GRV %v; GRV+get %v; retried codes %v",
			c.name, nreads, d1, d2, 100*frac[c.name], summarize(grvs), summarize(totals), retried)
	}
	if frac["dc2"] < 0.8 {
		t.Errorf("dc2 client: %.1f%% of reads served in dc2, want most", 100*frac["dc2"])
	}
	if frac["dc1"] > 0.2 {
		t.Errorf("dc1 client: %.1f%% of reads served in dc2, want few", 100*frac["dc1"])
	}

	// Linearizability: write in one region, read at once from the other.
	n := 1000
	if v := os.Getenv("MR_LIN_N"); v != "" {
		fmt.Sscan(v, &n)
	}
	for _, dir := range []struct {
		name      string
		from, to  fdb.Database
		key       string
		readAtVer bool
	}{
		{"write dc1, read dc2", c1, c2, "mrlab/lin/a", false},
		{"write dc2, read dc1", c2, c1, "mrlab/lin/b", false},
		{"write dc1, read dc1 at commit version", c1, c1, "mrlab/lin/c", true},
		{"write dc1, read dc2 at commit version", c1, c2, "mrlab/lin/d", true},
	} {
		stale := 0
		var commits, reads []time.Duration
		retried := map[int]int{}
		for i := 1; i <= n; i++ {
			cd, ver, err := commitWithVersion(dir.from, fdb.Key(dir.key), u64(i))
			if err != nil {
				t.Fatal(err)
			}
			rv := int64(0)
			if dir.readAtVer {
				rv = ver
			}
			_, tot, val, codes, err := readOnce(dir.to, fdb.Key(dir.key), rv)
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range codes {
				retried[c]++
			}
			if len(val) != 8 || binary.BigEndian.Uint64(val) != uint64(i) {
				stale++
			}
			commits, reads = append(commits, cd), append(reads, tot)
		}
		t.Logf("%s: %d rounds, stale reads %d; commit %v; read %v; retried codes %v", dir.name, n, stale, summarize(commits), summarize(reads), retried)
		if stale != 0 {
			t.Errorf("%s: %d stale reads out of %d", dir.name, stale, n)
		}
	}
}

// TestCommitLatency is experiments (2) and (6) for latency: sequential
// commits and GRVs in each mode, and the wait of a read at the commit
// version in the remote region (replication delay to its storage).
func TestCommitLatency(t *testing.T) {
	needLab(t, "all")
	modes := []string{"single", "nosat", "mr"}
	if v := os.Getenv("MR_MODES"); v != "" {
		modes = strings.Split(v, ",")
	}
	const n = 2000
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			l := startLab(t, mode)
			c1 := l.client("dc1")
			var commits, grvs []time.Duration
			for i := 0; i < n; i++ {
				d, _, err := commitWithVersion(c1, fdb.Key(fmt.Sprintf("mrlab/lat/%05d", i)), []byte(strings.Repeat("x", 100)))
				if err != nil {
					t.Fatal(err)
				}
				commits = append(commits, d)
				g, _, _, _, err := readOnce(c1, fdb.Key("mrlab/lat/00000"), 0)
				if err != nil {
					t.Fatal(err)
				}
				grvs = append(grvs, g)
			}
			t.Logf("mode %s: commit from dc1 %v", mode, summarize(commits))
			t.Logf("mode %s: GRV from dc1 %v", mode, summarize(grvs))
			if mode == "single" {
				return
			}
			c2 := l.client("dc2")
			// dev-mr returns while data distribution may still move
			// shards (healthy_repartitioning): wait for a settled cluster.
			if d, _ := waitStatus(c1, 120*time.Second, func(s *statusDoc) bool {
				return s.Cluster.Data.State.Name == "healthy" && s.Cluster.DatacenterLag.Versions < 1_000_000
			}); d < 0 {
				t.Fatal("cluster not settled within 120 s")
			}
			// A handle that never got a read version from a GRV refuses
			// every SetReadVersion read with 1007 transaction_too_old
			// (measured: 500 of 500 in the first run of this test): warm it.
			if _, _, _, _, err := readOnce(c2, fdb.Key("mrlab/lat/rep"), 0); err != nil {
				t.Fatal(err)
			}
			var at1, at2 []time.Duration
			failed := map[string][]int{}
			for i := 0; i < 500; i++ {
				_, v, err := commitWithVersion(c1, fdb.Key("mrlab/lat/rep"), u64(i))
				if err != nil {
					t.Fatal(err)
				}
				// Alternate which region reads first.
				order := []fdb.Database{c1, c2}
				if i%2 == 1 {
					order = []fdb.Database{c2, c1}
				}
				for _, db := range order {
					_, tot, _, codes, err := readOnce(db, fdb.Key("mrlab/lat/rep"), v)
					if err != nil {
						name := "dc1"
						if db == c2 {
							name = "dc2"
						}
						failed[name] = append(failed[name], codes...)
						continue
					}
					if db == c1 {
						at1 = append(at1, tot)
					} else {
						at2 = append(at2, tot)
					}
				}
			}
			t.Logf("mode %s: read at commit version, dc1 storage %v", mode, summarize(at1))
			t.Logf("mode %s: read at commit version, dc2 storage %v", mode, summarize(at2))
			if len(failed) > 0 {
				t.Logf("mode %s: reads at commit version that failed, with the codes retried: %v", mode, failed)
			}
			// Commit from the remote region: the client sends to the
			// primary's commit proxies.
			var c2commits []time.Duration
			for i := 0; i < 500; i++ {
				d, _, err := commitWithVersion(c2, fdb.Key(fmt.Sprintf("mrlab/lat2/%05d", i)), []byte("x"))
				if err != nil {
					t.Fatal(err)
				}
				c2commits = append(c2commits, d)
			}
			t.Logf("mode %s: commit from dc2 %v", mode, summarize(c2commits))
			if s, err := status(c1, 5000); err == nil {
				t.Logf("mode %s: datacenter_lag %+v, latency_probe %v", mode, s.Cluster.DatacenterLag, s.Cluster.LatencyProbe)
			}
		})
	}
}
