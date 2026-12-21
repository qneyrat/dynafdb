// Command dynafdb-bench is the load generator of the P4 campaign
// (docs/04-bench.md): the YCSB core workloads A-F against any DynamoDB
// endpoint, with aws-sdk-go-v2 (the real client) or hand-built JSON 1.0
// requests (-client raw, auth none only, cheaper on the client CPU).
//
//	dynafdb-bench create -endpoints URL -table T [-gsi n] [-billing ondemand|provisioned -rcu r -wcu w]
//	dynafdb-bench load   -endpoints URL,URL -table T -records N [-start S] [-clients C] [-batch 25]
//	dynafdb-bench run    -endpoints URL,URL -table T -workload A|B|C|D|E|F|W|H [-dist zipfian|uniform]
//	                     [-clients C] [-target ops/s] [-warmup 10s] [-duration 60s] [-records N]
//	                     [-hot-keys K] [-admin URL,URL] [-out result.json]
//	dynafdb-bench drop   -endpoints URL -table T [-out result.json]
//
// Schema: partition key pk (S, "p" + id/1000 on 7 digits), sort key sk
// (N, id); ten 92-byte fields, about 1000 bytes per item (DynamoDB size).
// Workload E is a Query "pk = :p AND sk >= :id" with Limit 1-100, so a
// scan stops at the end of its 1000-item partition. A metadata item (pk
// "meta", sk 0, attribute next) holds the next insert id, so that D and E
// runs extend the key space where the previous run stopped.
//
// No SDK retry (aws.NopRetryer): every throttling, 500 or 503 is counted
// in the error table, and latencies never include a client backoff. With
// -target, each client follows a fixed schedule and a latency is measured
// from the scheduled start (no coordinated omission). -admin lists the
// servers' admin listeners: CPU, FDB retries by code (1020 = conflict) and
// answers by status are read from /metrics before and after the window.
// The process stops (exit 4) when the free space of -guard-path falls
// under -min-free-mb.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: dynafdb-bench create|load|run|drop [flags]")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var err error
	switch os.Args[1] {
	case "create":
		err = cmdCreate(ctx, os.Args[2:])
	case "load":
		err = cmdLoad(ctx, os.Args[2:])
	case "run":
		err = cmdRun(ctx, os.Args[2:])
	case "drop":
		err = cmdDrop(ctx, os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "dynafdb-bench:", err)
		if errors.Is(err, errDisk) {
			os.Exit(4)
		}
		os.Exit(1)
	}
}

type common struct {
	endpoints, table, client, guardPath, out string
	minFreeMB                                int
}

func (c *common) flags(fs *flag.FlagSet) {
	fs.StringVar(&c.endpoints, "endpoints", "http://localhost:8000", "comma-separated endpoints; client i uses endpoint i mod n")
	fs.StringVar(&c.table, "table", "bench_ycsb", "table name")
	fs.StringVar(&c.client, "client", "sdk", "sdk (aws-sdk-go-v2) or raw (hand-built JSON, auth none)")
	fs.StringVar(&c.guardPath, "guard-path", "/", "file system whose free space is watched")
	fs.IntVar(&c.minFreeMB, "min-free-mb", 1024, "stop when -guard-path has less free space (0 disables)")
	fs.StringVar(&c.out, "out", "", "write the result as JSON to this file")
}

func (c *common) urls() []string { return strings.Split(c.endpoints, ",") }

var errDisk = errors.New("disk guard")

func (c *common) diskGuard() error {
	if c.minFreeMB <= 0 {
		return nil
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(c.guardPath, &st); err != nil {
		return err
	}
	free := int64(st.Bavail) * int64(st.Bsize) >> 20
	if free < int64(c.minFreeMB) {
		return fmt.Errorf("%w: %d MB free on %s, under %d MB", errDisk, free, c.guardPath, c.minFreeMB)
	}
	return nil
}

// conns builds one Client per goroutine, spread over the endpoints, with
// one HTTP connection pool per endpoint.
func (c *common) conns(n int) ([]Client, error) {
	urls := c.urls()
	hcs := make([]*http.Client, len(urls))
	for i := range urls {
		hcs[i] = newHTTPClient(n/len(urls) + 2)
	}
	sdks := make([]*sdkClient, len(urls))
	out := make([]Client, n)
	for i := range out {
		j := i % len(urls)
		switch c.client {
		case "sdk":
			if sdks[j] == nil {
				sdks[j] = newSDK(urls[j], c.table, hcs[j])
			}
			out[i] = sdks[j]
		case "raw":
			out[i] = &rawClient{hc: hcs[j], endpoint: urls[j], table: c.table}
		default:
			return nil, fmt.Errorf("unknown -client %q", c.client)
		}
	}
	return out, nil
}

func (c *common) admin() *dynamodb.Client {
	return newSDK(c.urls()[0], c.table, newHTTPClient(2)).c
}

func writeJSON(path string, v any) error {
	if path == "" {
		return nil
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

func cpuSeconds() float64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	tv := func(t syscall.Timeval) float64 { return float64(t.Sec) + float64(t.Usec)/1e6 }
	return tv(ru.Utime) + tv(ru.Stime)
}

// ---- create ----

func cmdCreate(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("create", flag.ExitOnError)
	var c common
	c.flags(fs)
	gsi := fs.Int("gsi", 0, "global secondary indexes gsi0..gsi<n-1> on attributes g0..g<n-1> (S, projection ALL)")
	billing := fs.String("billing", "ondemand", "ondemand or provisioned")
	rcu := fs.Int64("rcu", 1000, "provisioned read capacity (table and each GSI)")
	wcu := fs.Int64("wcu", 1000, "provisioned write capacity (table and each GSI)")
	_ = fs.Parse(args)
	in := &dynamodb.CreateTableInput{TableName: aws.String(c.table),
		AttributeDefinitions: []ddb.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: ddb.ScalarAttributeTypeN}},
		KeySchema: []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: ddb.KeyTypeRange}},
	}
	var pt *ddb.ProvisionedThroughput
	switch *billing {
	case "ondemand":
		in.BillingMode = ddb.BillingModePayPerRequest
	case "provisioned":
		in.BillingMode = ddb.BillingModeProvisioned
		pt = &ddb.ProvisionedThroughput{ReadCapacityUnits: rcu, WriteCapacityUnits: wcu}
		in.ProvisionedThroughput = pt
	default:
		return fmt.Errorf("unknown -billing %q", *billing)
	}
	for i := 0; i < *gsi; i++ {
		a := "g" + strconv.Itoa(i)
		in.AttributeDefinitions = append(in.AttributeDefinitions, ddb.AttributeDefinition{AttributeName: aws.String(a), AttributeType: ddb.ScalarAttributeTypeS})
		in.GlobalSecondaryIndexes = append(in.GlobalSecondaryIndexes, ddb.GlobalSecondaryIndex{IndexName: aws.String("gsi" + strconv.Itoa(i)),
			KeySchema:             []ddb.KeySchemaElement{{AttributeName: aws.String(a), KeyType: ddb.KeyTypeHash}},
			Projection:            &ddb.Projection{ProjectionType: ddb.ProjectionTypeAll},
			ProvisionedThroughput: pt})
	}
	adm := c.admin()
	t0 := time.Now()
	if _, err := adm.CreateTable(ctx, in); err != nil {
		return err
	}
	for {
		out, err := adm.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(c.table)})
		if err != nil {
			return err
		}
		if out.Table.TableStatus == ddb.TableStatusActive {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	fmt.Printf("created %s (%d GSI, %s) in %v\n", c.table, *gsi, *billing, time.Since(t0).Round(time.Millisecond))
	return nil
}

// ---- meta item ----

func readNext(ctx context.Context, adm *dynamodb.Client, table string) (int64, bool, error) {
	out, err := adm.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(table), ConsistentRead: aws.Bool(true),
		Key: map[string]ddb.AttributeValue{"pk": &ddb.AttributeValueMemberS{Value: "meta"}, "sk": &ddb.AttributeValueMemberN{Value: "0"}}})
	if err != nil || out.Item == nil {
		return 0, false, err
	}
	n, ok := out.Item["next"].(*ddb.AttributeValueMemberN)
	if !ok {
		return 0, false, nil
	}
	v, err := strconv.ParseInt(n.Value, 10, 64)
	return v, err == nil, err
}

func writeNext(ctx context.Context, adm *dynamodb.Client, table string, next int64) error {
	_, err := adm.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: map[string]ddb.AttributeValue{
		"pk": &ddb.AttributeValueMemberS{Value: "meta"}, "sk": &ddb.AttributeValueMemberN{Value: "0"},
		"next": &ddb.AttributeValueMemberN{Value: strconv.FormatInt(next, 10)}}})
	return err
}

// ---- load ----

// LoadResult is the outcome of the initial load.
type LoadResult struct {
	Records      int64              `json:"records"`
	Seconds      float64            `json:"seconds"`
	ItemsPerSec  float64            `json:"items_per_s"`
	MBPerSec     float64            `json:"mb_per_s"`
	Requests     int64              `json:"requests"`
	Unprocessed  int64              `json:"unprocessed_retried"`
	Errors       map[string]int     `json:"errors,omitempty"`
	BatchP50Ms   float64            `json:"batch_p50_ms"`
	BatchP99Ms   float64            `json:"batch_p99_ms"`
	ClientCPU    float64            `json:"client_cpu_s"`
	Server       map[string]float64 `json:"server,omitempty"`
	StoppedEarly string             `json:"stopped_early,omitempty"`
}

func cmdLoad(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	var c common
	c.flags(fs)
	records := fs.Int64("records", 1_000_000, "items to write")
	startID := fs.Int64("start", 0, "first id")
	clients := fs.Int("clients", 32, "concurrent writers")
	batch := fs.Int("batch", 25, "items per BatchWriteItem (1 = PutItem)")
	fieldLen := fs.Int("field-len", defaultField, "bytes per field")
	gsiAttrs := fs.Int("gsi-attrs", 0, "GSI key attributes g0.. written in every item")
	adminURLs := fs.String("admin", "", "comma-separated admin /metrics URLs of the servers")
	_ = fs.Parse(args)
	if err := c.diskGuard(); err != nil {
		return err
	}
	cs, err := c.conns(*clients)
	if err != nil {
		return err
	}
	mhc := newHTTPClient(4)
	var before sample
	if *adminURLs != "" {
		if before, err = scrape(ctx, mhc, strings.Split(*adminURLs, ",")); err != nil {
			return err
		}
	}
	var (
		nextID      atomic.Int64
		written     atomic.Int64
		reqs, unpr  atomic.Int64
		mu          sync.Mutex
		errs        = map[string]int{}
		hist        Hist
		stopped     atomic.Value
		wg          sync.WaitGroup
		end         = *startID + *records
		cpu0, t0    = cpuSeconds(), time.Now()
		ctx2, abort = context.WithCancel(ctx)
	)
	defer abort()
	nextID.Store(*startID)
	go func() { // progress + disk guard
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		last := int64(0)
		for {
			select {
			case <-ctx2.Done():
				return
			case <-t.C:
				n := written.Load()
				fmt.Fprintf(os.Stderr, "  t=%5.0fs %10d items %8.0f items/s\n", time.Since(t0).Seconds(), n, float64(n-last)/10)
				last = n
				if err := c.diskGuard(); err != nil {
					stopped.Store(err.Error())
					abort()
					return
				}
			}
		}
	}()
	for i := 0; i < *clients; i++ {
		wg.Add(1)
		go func(cl Client, seed uint64) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(seed, uint64(time.Now().UnixNano())))
			var h Hist
			defer func() { mu.Lock(); hist.Merge(&h); mu.Unlock() }()
			for ctx2.Err() == nil {
				from := nextID.Add(int64(*batch)) - int64(*batch)
				if from >= end {
					return
				}
				to := min(from+int64(*batch), end)
				items := make([]*Item, 0, to-from)
				for id := from; id < to; id++ {
					items = append(items, makeItem(r, id, *fieldLen, *gsiAttrs))
				}
				for attempt := 0; len(items) > 0 && ctx2.Err() == nil; attempt++ {
					s := time.Now()
					var left []*Item
					var err error
					if len(items) == 1 && *batch == 1 {
						err = cl.Put(ctx2, items[0])
						if err != nil {
							left = items
						}
					} else {
						left, err = cl.BatchPut(ctx2, items)
					}
					reqs.Add(1)
					if err != nil {
						if ctx2.Err() != nil {
							return
						}
						mu.Lock()
						errs[errKind(err)]++
						mu.Unlock()
						time.Sleep(time.Duration(min(attempt+1, 20)) * 50 * time.Millisecond)
						continue
					}
					h.Record(time.Since(s))
					written.Add(int64(len(items) - len(left)))
					if len(left) > 0 {
						unpr.Add(int64(len(left)))
						time.Sleep(time.Duration(min(attempt+1, 20)) * 10 * time.Millisecond)
					}
					items = left
				}
			}
		}(cs[i], uint64(i))
	}
	wg.Wait()
	abort()
	el := time.Since(t0).Seconds()
	n := written.Load()
	res := &LoadResult{Records: n, Seconds: el, ItemsPerSec: float64(n) / el, MBPerSec: float64(n) * 1000 / el / 1e6,
		Requests: reqs.Load(), Unprocessed: unpr.Load(), Errors: errs,
		BatchP50Ms: float64(hist.Quantile(.5)) / 1e6, BatchP99Ms: float64(hist.Quantile(.99)) / 1e6,
		ClientCPU: cpuSeconds() - cpu0}
	if s, ok := stopped.Load().(string); ok {
		res.StoppedEarly = s
	}
	if *adminURLs != "" {
		after, err := scrape(ctx, mhc, strings.Split(*adminURLs, ","))
		if err == nil {
			res.Server = delta(before, after)
		}
	}
	if res.StoppedEarly == "" && ctx.Err() == nil {
		if err := writeNext(ctx, c.admin(), c.table, end); err != nil {
			return err
		}
	}
	fmt.Printf("loaded %d items in %.1f s: %.0f items/s, %.1f MB/s, %d requests, %d unprocessed retried, batch p50 %.1f ms p99 %.1f ms, client CPU %.1f s\n",
		n, el, res.ItemsPerSec, res.MBPerSec, res.Requests, res.Unprocessed, res.BatchP50Ms, res.BatchP99Ms, res.ClientCPU)
	if len(errs) > 0 {
		fmt.Println("errors:", errs)
	}
	printServer(res.Server, el, n)
	if err := writeJSON(c.out, res); err != nil {
		return err
	}
	if res.StoppedEarly != "" {
		return fmt.Errorf("%w: %s", errDisk, res.StoppedEarly)
	}
	return nil
}

// ---- run ----

// RunOutput is the JSON written by run.
type RunOutput struct {
	Workload  string             `json:"workload"`
	Desc      string             `json:"desc"`
	Dist      string             `json:"dist"`
	Client    string             `json:"client"`
	Clients   int                `json:"clients"`
	Endpoints int                `json:"endpoints"`
	Target    float64            `json:"target_ops_s"`
	Records   int64              `json:"records"`
	HotKeys   int                `json:"hot_keys,omitempty"`
	Label     string             `json:"label,omitempty"`
	ClientCPU float64            `json:"client_cpu_s"`
	Server    map[string]float64 `json:"server,omitempty"`
	Result    *RunResult         `json:"result"`
	Started   time.Time          `json:"started"`
}

func cmdRun(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	var c common
	c.flags(fs)
	wl := fs.String("workload", "A", "A, B, C, D, E, F (YCSB core), W (PutItem) or H (hot ADD)")
	dist := fs.String("dist", "", "key distribution override: zipfian or uniform (D is always latest)")
	clients := fs.Int("clients", 16, "concurrent clients (one request in flight each)")
	target := fs.Float64("target", 0, "total target ops/s (0: as fast as possible)")
	warmup := fs.Duration("warmup", 10*time.Second, "warmup, not measured")
	dur := fs.Duration("duration", 60*time.Second, "measured window")
	records := fs.Int64("records", 0, "key space for reads (default: the meta item's next id)")
	hotKeys := fs.Int("hot-keys", 1, "workload H: number of hot keys")
	maxScan := fs.Int("max-scan", 100, "workload E: maximum Query Limit")
	fieldLen := fs.Int("field-len", defaultField, "bytes per field")
	gsiAttrs := fs.Int("gsi-attrs", 0, "GSI key attributes g0.. written by put and insert")
	adminURLs := fs.String("admin", "", "comma-separated admin /metrics URLs of the servers")
	label := fs.String("label", "", "free label stored in the JSON")
	report := fs.Duration("report", 10*time.Second, "progress interval")
	_ = fs.Parse(args)
	mix, ok := Workloads[strings.ToUpper(*wl)]
	if !ok {
		return fmt.Errorf("unknown workload %q", *wl)
	}
	if *dist != "" && mix.Dist != "latest" && mix.Dist != "hot" {
		mix.Dist = *dist
	}
	if err := c.diskGuard(); err != nil {
		return err
	}
	adm := c.admin()
	next, found, err := readNext(ctx, adm, c.table)
	if err != nil {
		return err
	}
	if *records == 0 {
		if !found && mix.Dist != "hot" {
			return errors.New("no meta item: give -records")
		}
		*records = next
	}
	if !found {
		next = *records
	}
	cs, err := c.conns(*clients)
	if err != nil {
		return err
	}
	mhc := newHTTPClient(4)
	var adminList []string
	if *adminURLs != "" {
		adminList = strings.Split(*adminURLs, ",")
	}
	cfg := RunConfig{Workload: *wl, Mix: mix, Clients: *clients, Target: *target, Warmup: *warmup, Duration: *dur,
		Records: *records, NextID: next, HotKeys: *hotKeys, MaxScan: *maxScan, FieldLen: *fieldLen, GSIAttrs: *gsiAttrs,
		Report: *report, Conns: cs, Progress: os.Stderr, DiskGuard: c.diskGuard}
	out := &RunOutput{Workload: strings.ToUpper(*wl), Desc: mix.Desc, Dist: mix.Dist, Client: c.client, Clients: *clients,
		Endpoints: len(c.urls()), Target: *target, Records: *records, Label: *label, Started: time.Now()}
	if mix.Dist == "hot" {
		out.HotKeys = *hotKeys
	}
	// The server counters are read at the end of the warmup and at the end
	// of the window.
	var before sample
	var cpu0 float64
	var sw sync.WaitGroup
	sw.Add(1)
	go func() {
		defer sw.Done()
		select {
		case <-time.After(*warmup):
		case <-ctx.Done():
			return
		}
		cpu0 = cpuSeconds()
		if len(adminList) > 0 {
			before, _ = scrape(ctx, mhc, adminList)
		}
	}()
	res, err := Run(ctx, cfg)
	sw.Wait()
	if err != nil {
		return err
	}
	out.ClientCPU = cpuSeconds() - cpu0
	if len(adminList) > 0 && before != nil {
		if after, err := scrape(ctx, mhc, adminList); err == nil {
			out.Server = delta(before, after)
		}
	}
	out.Result = res
	if res.NextID > next {
		if err := writeNext(ctx, adm, c.table, res.NextID); err != nil {
			fmt.Fprintln(os.Stderr, "warning: meta item not updated:", err)
		}
	}
	fmt.Printf("workload %s (%s, %s), %d clients on %d endpoint(s), client %s, target %.0f\n",
		out.Workload, mix.Desc, mix.Dist, *clients, len(c.urls()), c.client, *target)
	printResult(os.Stdout, res)
	fmt.Printf("client CPU %.1f s (%.2f cores, %.1f us/op)\n", out.ClientCPU, out.ClientCPU/res.Seconds,
		out.ClientCPU/res.Seconds/res.Attempts*1e6)
	ops := uint64(0)
	for _, s := range res.Ops {
		ops += s.Count
	}
	printServer(out.Server, res.Seconds, int64(ops))
	return writeJSON(c.out, out)
}

// printServer summarizes the server counters of a window.
func printServer(m map[string]float64, seconds float64, ops int64) {
	if len(m) == 0 {
		return
	}
	cpu := sumPrefix(m, "process_cpu_seconds_total")
	conf := sumPrefix(m, "dynafdb_fdb_retry_errors_total", `code="1020"`)
	retries := sumPrefix(m, "dynafdb_fdb_retry_errors_total")
	commits := sumPrefix(m, "dynafdb_fdb_commit_duration_seconds_count")
	commitSum := sumPrefix(m, "dynafdb_fdb_commit_duration_seconds_sum")
	gc := sumPrefix(m, "go_gc_duration_seconds_count")
	gcSum := sumPrefix(m, "go_gc_duration_seconds_sum")
	fmt.Printf("server: CPU %.2f cores (%.0f us/op), %d FDB retries (%d conflicts 1020, %.3f per op), %d commits (mean %.2f ms), %d GC (%.1f ms STW total)\n",
		cpu/seconds, cpu/float64(max(ops, 1))*1e6, int64(retries), int64(conf), conf/float64(max(ops, 1)), int64(commits),
		commitSum/max(commits, 1)*1e3, int64(gc), gcSum*1e3)
	var bad []string
	for _, k := range sortedKeys(m) {
		if strings.HasPrefix(k, "dynafdb_requests_total") && !strings.Contains(k, `status="200"`) {
			bad = append(bad, fmt.Sprintf("%s=%d", strings.TrimPrefix(k, "dynafdb_requests_total"), int64(m[k])))
		}
	}
	if len(bad) > 0 {
		sort.Strings(bad)
		fmt.Println("server non-200:", strings.Join(bad, " "))
	}
}

// ---- drop ----

func cmdDrop(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("drop", flag.ExitOnError)
	var c common
	c.flags(fs)
	_ = fs.Parse(args)
	adm := c.admin()
	t0 := time.Now()
	out, err := adm.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(c.table)})
	if err != nil {
		return err
	}
	call := time.Since(t0)
	for {
		_, err := adm.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(c.table)})
		var nf *ddb.ResourceNotFoundException
		if errors.As(err, &nf) {
			break
		}
		if err != nil {
			return err
		}
		if time.Since(t0) > 10*time.Minute {
			return errors.New("table still there after 10 min")
		}
		time.Sleep(20 * time.Millisecond)
	}
	gone := time.Since(t0)
	fmt.Printf("DeleteTable %s: answered %s in %v, gone (DescribeTable not found) after %v\n",
		c.table, out.TableDescription.TableStatus, call.Round(time.Microsecond), gone.Round(time.Millisecond))
	return writeJSON(c.out, map[string]any{"table": c.table, "call_ms": float64(call) / 1e6, "gone_ms": float64(gone) / 1e6,
		"status": string(out.TableDescription.TableStatus), "go": runtime.Version()})
}
