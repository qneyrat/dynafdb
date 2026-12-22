package backup_test

// Measurements for decision Q4 (docs/00-decisions.md), skipped unless
// BACKUP_MEASURE is set:
//
//	container exec -i -w /src -e BACKUP_MEASURE=1 -e BACKUP_MEASURE_MB=1024 \
//	  -e GOCACHE=/cache/go-build -e GOMODCACHE=/cache/go-mod dynafdb-dev \
//	  go test -run TestMeasure -v -timeout 60m ./internal/backup/

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/types"
)

func measureEnv(t *testing.T) *env {
	if os.Getenv("BACKUP_MEASURE") == "" {
		t.Skip("BACKUP_MEASURE not set")
	}
	e := newEnv(t, backup.Config{Now: time.Now, LatestLag: time.Second})
	e.clock = nil
	e.eng.Now = time.Now
	return e
}

// putN writes items i in [from, to) of size bytes through the engine with
// workers goroutines and returns the latencies.
func putN(t *testing.T, e *env, table string, from, to, size, workers int) []time.Duration {
	ctx := context.Background()
	var next atomic.Int64
	next.Store(int64(from))
	var mu sync.Mutex
	var lat []time.Duration
	var wg sync.WaitGroup
	pad := strings.Repeat("x", size)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var mine []time.Duration
			for {
				i := int(next.Add(1) - 1)
				if i >= to {
					break
				}
				in := &api.PutItemInput{TableName: aws.String(table), Item: types.Item{
					"pk":  types.S(fmt.Sprintf("k%09d", i)),
					"g":   types.S(fmt.Sprintf("g%d", i%100)),
					"pad": types.S(pad),
				}}
				t0 := time.Now()
				if _, err := e.eng.PutItem(ctx, in); err != nil {
					t.Error(err)
					return
				}
				mine = append(mine, time.Since(t0))
			}
			mu.Lock()
			lat = append(lat, mine...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return lat
}

func pct(l []time.Duration, p float64) time.Duration {
	if len(l) == 0 {
		return 0
	}
	sort.Slice(l, func(i, j int) bool { return l[i] < l[j] })
	return l[int(float64(len(l)-1)*p)]
}

func (e *env) waitFor(what string, cond func() bool) time.Duration {
	e.t.Helper()
	start := time.Now()
	for !cond() {
		if time.Since(start) > 50*time.Minute {
			e.t.Fatalf("%s: timeout", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
	return time.Since(start)
}

// TestMeasureWriteCost compares PutItem throughput and latency on a table
// without journal, with PITR (new images) and during an on-demand backup
// (new and old images), for new keys then overwrites.
func TestMeasureWriteCost(t *testing.T) {
	e := measureEnv(t)
	ctx := context.Background()
	const size, workers = 1000, 32
	n, _ := strconv.Atoi(os.Getenv("BACKUP_MEASURE_N"))
	if n <= 0 {
		n = 20000
	}
	for _, mode := range []string{"plain", "pitr", "capture"} {
		name := "wc-" + mode
		e.createSimple(name)
		switch mode {
		case "pitr":
			e.enablePITR(name, 0)
			e.runJobs()
		case "capture":
			// A backup that stays CREATING (no runner): its capture keeps
			// the journal on with old images.
			if _, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String(name), BackupName: aws.String("hold")}); err != nil {
				t.Fatal(err)
			}
		}
		for _, phase := range []string{"insert", "overwrite"} {
			start := time.Now()
			lat := putN(t, e, name, 0, n, size, workers)
			el := time.Since(start)
			fmt.Printf("WRITECOST mode=%s phase=%s ops=%d secs=%.2f ops/s=%.0f p50=%s p99=%s\n",
				mode, phase, len(lat), el.Seconds(), float64(len(lat))/el.Seconds(), pct(lat, 0.5), pct(lat, 0.99))
		}
	}
}

// TestMeasure1GB loads BACKUP_MEASURE_MB megabytes (4 KB items, one GSI),
// then times an on-demand backup, its restore, the PITR base copy and a
// point-in-time restore, with 16 concurrent tasks.
func TestMeasure1GB(t *testing.T) {
	e := measureEnv(t)
	ctx := context.Background()
	mb, _ := strconv.Atoi(os.Getenv("BACKUP_MEASURE_MB"))
	if mb <= 0 {
		mb = 1024
	}
	const size = 4000
	n := mb * 1_000_000 / size
	e.createSimple("big")
	start := time.Now()
	lat := putN(t, e, "big", 0, n, size, 64)
	el := time.Since(start)
	fmt.Printf("MEASURE load items=%d MB=%d secs=%.1f MB/s=%.1f p99=%s\n", len(lat), mb, el.Seconds(), float64(mb)/el.Seconds(), pct(lat, 0.99))

	stop := e.runner(16)
	defer stop()
	active := func(table string) bool {
		d, err := e.client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(table)})
		return err == nil && d.Table.TableStatus == ddb.TableStatusActive // transient 503s are retried
	}
	if os.Getenv("BACKUP_MEASURE_ONLY") == "pitr" {
		goto pitr
	}
	{
		cb, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("big"), BackupName: aws.String("big-1")})
		if err != nil {
			t.Fatal(err)
		}
		arn := cb.BackupDetails.BackupArn
		d := e.waitFor("backup", func() bool {
			r, err := e.client.DescribeBackup(ctx, &dynamodb.DescribeBackupInput{BackupArn: arn})
			return err == nil && r.BackupDescription.BackupDetails.BackupStatus == ddb.BackupStatusAvailable
		})
		fmt.Printf("MEASURE backup secs=%.1f MB/s=%.1f\n", d.Seconds(), float64(mb)/d.Seconds())

		if _, err := e.client.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: arn, TargetTableName: aws.String("big-r")}); err != nil {
			t.Fatal(err)
		}
		d = e.waitFor("restore", func() bool { return active("big-r") })
		fmt.Printf("MEASURE restore (items + GSI) secs=%.1f MB/s=%.1f\n", d.Seconds(), float64(mb)/d.Seconds())
	}
pitr:

	e.enablePITR("big", 0)
	d := e.waitFor("pitr base", func() bool { return e.pitr("big").EarliestRestorableDateTime != nil })
	fmt.Printf("MEASURE pitr-base secs=%.1f MB/s=%.1f\n", d.Seconds(), float64(mb)/d.Seconds())
	// Overwrite 10 % of the table, then restore to a time after it (the
	// journal replay: 10 % of the items).
	start = time.Now()
	putN(t, e, "big", 0, n/10, size, 64)
	fmt.Printf("MEASURE overwrite10%% secs=%.1f\n", time.Since(start).Seconds())
	at := time.Now()
	time.Sleep(2 * time.Second)
	start = time.Now()
	if err := e.restoreAt("big", "big-p", at); err != nil {
		t.Fatal(err)
	}
	fmt.Printf("MEASURE pitr-request (cut) secs=%.2f\n", time.Since(start).Seconds())
	d = e.waitFor("pitr restore", func() bool { return active("big-p") })
	fmt.Printf("MEASURE pitr-restore (base + replay 10%%) secs=%.1f MB/s=%.1f\n", d.Seconds(), float64(mb)/d.Seconds())
}
