package restore

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

const (
	orders = "orders" // pk S, sk N; GSI byG (g, sk), LSI byS (pk, s); stream; PITR
	audit  = "audit"  // pk S; written with orders by the transactions
	// versionsPerDay is how far B is advanced past the restored version:
	// FoundationDB gives about a million versions per second.
	versionsPerDay = 86400 * 1000000
)

// ---- Processes

// tool finds a FoundationDB program, also where the packages put those
// that are not in PATH.
func tool(t *testing.T, name string) string {
	t.Helper()
	if p, err := exec.LookPath(name); err == nil {
		return p
	}
	for _, p := range []string{"/usr/sbin/" + name, "/usr/lib/foundationdb/backup_agent/" + name} {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	if os.Getenv("DYNAFDB_REQUIRE_RESTORE") != "" {
		t.Fatalf("%s not found", name)
	}
	t.Skipf("%s not found", name)
	return ""
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// start runs a program until the test ends or kill.
func start(t *testing.T, log, name string, args ...string) (kill func()) {
	t.Helper()
	f, err := os.Create(log)
	if err != nil {
		t.Fatal(err)
	}
	c := exec.Command(name, args...)
	c.Stdout, c.Stderr = f, f
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	kill = sync.OnceFunc(func() {
		_ = c.Process.Signal(syscall.SIGKILL)
		_ = c.Wait()
		f.Close()
	})
	t.Cleanup(func() {
		kill()
		if t.Failed() {
			if b, err := os.ReadFile(log); err == nil {
				t.Logf("%s:\n%s", filepath.Base(log), b[max(0, len(b)-3000):])
			}
		}
	})
	return kill
}

// run runs a command to its end and returns its output.
func run(t *testing.T, timeout time.Duration, name string, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", filepath.Base(name), strings.Join(args, " "), err, out)
	}
	return string(out)
}

// cluster is a one-process FoundationDB cluster.
type cluster struct {
	t    *testing.T
	dir  string
	file string
	kill func()
}

func newCluster(t *testing.T, name string) *cluster {
	t.Helper()
	dir := filepath.Join(t.TempDir(), name)
	for _, d := range []string{"data", "log"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	addr := fmt.Sprintf("127.0.0.1:%d", freePort(t))
	c := &cluster{t: t, dir: dir, file: filepath.Join(dir, "fdb.cluster")}
	if err := os.WriteFile(c.file, []byte(name+":restore@"+addr+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	c.kill = start(t, filepath.Join(dir, "fdbserver.out"), tool(t, "fdbserver"), "-p", addr, "-C", c.file,
		"-d", filepath.Join(dir, "data"), "-L", filepath.Join(dir, "log"),
		"--memory", "1GiB", "--storage-memory", "256MiB", "--cache-memory", "64MiB", "--maxlogssize", "50MiB",
		"--knob_disable_posix_kernel_aio", "1")
	c.cli("configure new single ssd")
	waitFor(t, time.Minute, name+" available", func() bool {
		return strings.Contains(c.cli("status minimal"), "is available")
	})
	return c
}

func (c *cluster) cli(cmd string) string {
	c.t.Helper()
	return run(c.t, 40*time.Second, tool(c.t, "fdbcli"), "-C", c.file, "--timeout", "30", "--exec", cmd)
}

func (c *cluster) version() int64 {
	c.t.Helper()
	v, err := strconv.ParseInt(strings.TrimSpace(c.cli("getversion")), 10, 64)
	if err != nil {
		c.t.Fatal(err)
	}
	return v
}

// advance moves the cluster's version to at least v and waits until it has
// served for 5 s without a stop: after a jump of a day, reads answer for
// about a second, then wait some 10 s (7.4.8; no stop for 1000 s).
func (c *cluster) advance(v int64) {
	c.t.Helper()
	t0 := time.Now()
	c.cli(fmt.Sprintf("advanceversion %d", v))
	since := time.Now()
	waitFor(c.t, 2*time.Minute, "cluster serving after advanceversion", func() bool {
		out, err := exec.Command(tool(c.t, "fdbcli"), "-C", c.file, "--timeout", "2",
			"--exec", "writemode on; set advanced 1; get advanced; clear advanced").CombinedOutput()
		if err != nil || !strings.Contains(string(out), "`advanced' is `1'") {
			since = time.Now()
		}
		return time.Since(since) > 5*time.Second
	})
	c.t.Logf("version advanced to %d, serving after %v", v, since.Sub(t0).Round(100*time.Millisecond))
}

func (c *cluster) agent() (kill func()) {
	c.t.Helper()
	return start(c.t, filepath.Join(c.dir, "agent.out"), tool(c.t, "backup_agent"), "-C", c.file)
}

// server is a dynafdb process.
type server struct {
	url, admin string
	kill       func()
	db         *dynamodb.Client
}

func newServer(t *testing.T, bin string, c *cluster) *server {
	t.Helper()
	api, admin := freePort(t), freePort(t)
	s := &server{url: fmt.Sprintf("http://127.0.0.1:%d", api), admin: fmt.Sprintf("http://127.0.0.1:%d", admin)}
	s.kill = start(t, filepath.Join(c.dir, "dynafdb.out"), bin, "-cluster-file", c.file, "-cell", "restore", "-auth", "none",
		"-listen", fmt.Sprintf("127.0.0.1:%d", api), "-admin-listen", fmt.Sprintf("127.0.0.1:%d", admin),
		"-metrics-cell-every", "1s", "-backup-maintain-every", "1s", "-backup-latest-lag", "3s", "-throttle=off")
	cfg := aws.Config{Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("x", "x", "")}
	s.db = dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = &s.url })
	waitFor(t, 30*time.Second, "server ready", func() bool {
		code, _ := get(s.admin + "/readyz")
		return code == http.StatusOK
	})
	return s
}

func get(url string) (int, string) {
	r, err := http.Get(url)
	if err != nil {
		return 0, ""
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	return r.StatusCode, string(b)
}

func waitFor(t *testing.T, d time.Duration, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(d); ; time.Sleep(200 * time.Millisecond) {
		if ok() {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("%s: not after %v", what, d)
		}
	}
}

// ---- Model

// state is the items of a table by key, each written as one string.
type state map[string]string

func (s state) equal(o state) bool { return maps.Equal(s, o) }

// snapshot is both tables after a write.
type snapshot struct {
	orders, audit state
	at            time.Time // when the write was acknowledged
	records       int       // stream records of orders so far
}

func canon(av ddb.AttributeValue) string {
	switch v := av.(type) {
	case *ddb.AttributeValueMemberS:
		return "S" + strconv.Quote(v.Value)
	case *ddb.AttributeValueMemberN:
		return "N" + v.Value
	case *ddb.AttributeValueMemberB:
		return fmt.Sprintf("B%x", v.Value)
	}
	return fmt.Sprintf("%T", av)
}

func canonItem(it map[string]ddb.AttributeValue) string {
	names := slices.Sorted(maps.Keys(it))
	var b strings.Builder
	for _, n := range names {
		fmt.Fprintf(&b, "%s=%s;", n, canon(it[n]))
	}
	return b.String()
}

func str(v string) ddb.AttributeValue { return &ddb.AttributeValueMemberS{Value: v} }
func num(v int) ddb.AttributeValue    { return &ddb.AttributeValueMemberN{Value: strconv.Itoa(v)} }

func itemKey(it map[string]ddb.AttributeValue) string {
	if sk, ok := it["sk"]; ok {
		return canon(it["pk"]) + "/" + canon(sk)
	}
	return canon(it["pk"])
}

func orderKey(n int) map[string]ddb.AttributeValue {
	return map[string]ddb.AttributeValue{"pk": str(fmt.Sprintf("p%d", n%40)), "sk": num(n % 7)}
}

// writer makes writes 1, 2, 3... and keeps the state after each: log[k] is
// the tables after write k.
type writer struct {
	db  *dynamodb.Client
	cur map[string]map[string]ddb.AttributeValue // orders, by key
	aud state
	log []snapshot
}

func newWriter(db *dynamodb.Client) *writer {
	return &writer{db: db, cur: map[string]map[string]ddb.AttributeValue{}, aud: state{}, log: []snapshot{{orders: state{}, audit: state{}}}}
}

// order is the item write n puts.
func order(n int) map[string]ddb.AttributeValue {
	it := orderKey(n)
	it["n"], it["g"], it["s"] = num(n), str(fmt.Sprintf("g%d", n%5)), str(fmt.Sprintf("s%d", n%3))
	if n%97 == 0 {
		it["big"] = &ddb.AttributeValueMemberB{Value: bytes.Repeat([]byte{byte(n)}, 250_000)} // several FDB values
	}
	return it
}

// transaction is write n, when it is one: two tables, a token.
func transaction(n int) *dynamodb.TransactWriteItemsInput {
	return &dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(fmt.Sprintf("token-%d", n)), TransactItems: []ddb.TransactWriteItem{
		{Put: &ddb.Put{TableName: aws.String(orders), Item: order(n)}},
		{Put: &ddb.Put{TableName: aws.String(audit), Item: map[string]ddb.AttributeValue{"pk": str(fmt.Sprintf("a%d", n%30)), "n": num(n)}}},
	}}
}

func isTransaction(n int) bool { return n%7 == 0 }

// next makes the next write.
func (w *writer) next(ctx context.Context) error {
	n := len(w.log)
	key := orderKey(n)
	k := itemKey(key)
	old, aud, records := w.cur[k], w.aud, 1
	var now map[string]ddb.AttributeValue
	var err error
	switch {
	case isTransaction(n):
		now = order(n)
		aud = maps.Clone(aud)
		it := map[string]ddb.AttributeValue{"pk": str(fmt.Sprintf("a%d", n%30)), "n": num(n)}
		aud[itemKey(it)] = canonItem(it)
		_, err = w.db.TransactWriteItems(ctx, transaction(n))
	case n%11 == 0:
		if old == nil {
			records = 0
		}
		_, err = w.db.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(orders), Key: key})
	case n%3 == 0:
		now = maps.Clone(old)
		if now == nil {
			now = maps.Clone(key)
		}
		c := 0
		if v, ok := now["c"].(*ddb.AttributeValueMemberN); ok {
			c, _ = strconv.Atoi(v.Value)
		}
		now["c"], now["g"] = num(c+1), str(fmt.Sprintf("g%d", n%4))
		_, err = w.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String(orders), Key: key,
			UpdateExpression: aws.String("SET g = :g ADD c :one"), ExpressionAttributeValues: map[string]ddb.AttributeValue{":g": now["g"], ":one": num(1)}})
	default:
		now = order(n)
		_, err = w.db.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(orders), Item: now})
	}
	if err != nil {
		return err
	}
	prev := w.log[n-1]
	st := maps.Clone(prev.orders)
	if now == nil {
		delete(w.cur, k)
		delete(st, k)
	} else {
		w.cur[k] = now
		st[k] = canonItem(now)
	}
	w.aud = aud
	w.log = append(w.log, snapshot{orders: st, audit: aud, at: time.Now(), records: prev.records + records})
	return nil
}

// ---- Reads

func scan(t *testing.T, db *dynamodb.Client, table, index string) state {
	t.Helper()
	in := &dynamodb.ScanInput{TableName: &table}
	if index != "" {
		in.IndexName = &index
	}
	out := state{}
	for {
		p, err := db.Scan(context.Background(), in)
		if err != nil {
			t.Fatalf("Scan %s %s: %v", table, index, err)
		}
		for _, it := range p.Items {
			out[itemKey(it)] = canonItem(it)
		}
		if p.LastEvaluatedKey == nil {
			return out
		}
		in.ExclusiveStartKey = p.LastEvaluatedKey
	}
}

// shardReader follows one shard.
type shardReader struct {
	id   string
	it   string
	seen []string // "<sequence number> <event> <key>"
	last string   // sequence number
}

func streamARN(t *testing.T, s *server) string {
	t.Helper()
	d, err := s.db.DescribeTable(context.Background(), &dynamodb.DescribeTableInput{TableName: aws.String(orders)})
	if err != nil || d.Table.LatestStreamArn == nil {
		t.Fatalf("no stream: %v", err)
	}
	return *d.Table.LatestStreamArn
}

// streams calls an operation of DynamoDB Streams (the SDK's package for it
// is not a dependency of dynafdb).
func (s *server) streams(op string, in map[string]string, out any) error {
	body, _ := json.Marshal(in)
	req, err := http.NewRequest(http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDBStreams_20120810."+op)
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	b, err := io.ReadAll(r.Body)
	if err != nil || r.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %d %s %v", op, r.StatusCode, b, err)
	}
	return json.Unmarshal(b, out)
}

// shards opens a reader per shard, from the oldest record, or after the
// last one the readers of from had read.
func shards(t *testing.T, s *server, from []*shardReader) []*shardReader {
	t.Helper()
	arn := streamARN(t, s)
	var d struct {
		StreamDescription struct{ Shards []struct{ ShardId string } }
	}
	if err := s.streams("DescribeStream", map[string]string{"StreamArn": arn}, &d); err != nil {
		t.Fatal(err)
	}
	last := map[string]string{}
	for _, r := range from {
		last[r.id] = r.last
	}
	var out []*shardReader
	for _, sh := range d.StreamDescription.Shards {
		in := map[string]string{"StreamArn": arn, "ShardId": sh.ShardId, "ShardIteratorType": "TRIM_HORIZON"}
		if l := last[sh.ShardId]; l != "" {
			in["ShardIteratorType"], in["SequenceNumber"] = "AFTER_SEQUENCE_NUMBER", l
		}
		var g struct{ ShardIterator string }
		if err := s.streams("GetShardIterator", in, &g); err != nil {
			t.Fatal(err)
		}
		out = append(out, &shardReader{id: sh.ShardId, it: g.ShardIterator})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
	return out
}

// read reads one page and reports whether it held records.
func (r *shardReader) read(s *server) (bool, error) {
	if r.it == "" {
		return false, nil
	}
	var p struct {
		NextShardIterator string
		Records           []struct {
			EventName string `json:"eventName"`
			Dynamodb  struct {
				SequenceNumber string
				Keys           map[string]map[string]string
			} `json:"dynamodb"`
		}
	}
	if err := s.streams("GetRecords", map[string]string{"ShardIterator": r.it}, &p); err != nil {
		return false, err
	}
	for _, rec := range p.Records {
		d := rec.Dynamodb
		r.seen = append(r.seen, fmt.Sprintf("%s %s %s/%s", d.SequenceNumber, rec.EventName, d.Keys["pk"]["S"], d.Keys["sk"]["N"]))
		r.last = d.SequenceNumber
	}
	r.it = p.NextShardIterator
	return len(p.Records) > 0, nil
}

// drain reads every record there is.
func drain(t *testing.T, s *server, rs []*shardReader) (n int) {
	t.Helper()
	for _, r := range rs {
		for {
			more, err := r.read(s)
			if err != nil {
				t.Fatal(err)
			}
			if !more {
				break
			}
		}
		n += len(r.seen)
	}
	return n
}

func active(t *testing.T, s *server, table string) {
	t.Helper()
	waitFor(t, 2*time.Minute, table+" ACTIVE", func() bool {
		d, err := s.db.DescribeTable(context.Background(), &dynamodb.DescribeTableInput{TableName: &table})
		return err == nil && d.Table.TableStatus == ddb.TableStatusActive
	})
}

// diff names a few keys two states disagree on.
func diff(got, want state) string {
	var out []string
	for k := range want {
		if got[k] != want[k] {
			out = append(out, fmt.Sprintf("%s: got %.80q, want %.80q", k, got[k], want[k]))
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			out = append(out, fmt.Sprintf("%s: got %.80q, want nothing", k, got[k]))
		}
	}
	sort.Strings(out)
	return fmt.Sprintf("%d differences\n%s", len(out), strings.Join(out[:min(5, len(out))], "\n"))
}

// ---- Test

func TestLossOfTheCluster(t *testing.T) {
	if testing.Short() {
		t.Skip("-short")
	}
	for _, p := range []string{"fdbserver", "fdbcli", "fdbbackup", "fdbrestore", "backup_agent"} {
		tool(t, p)
	}
	ctx := context.Background()
	dir := t.TempDir()
	bin := filepath.Join(dir, "dynafdb")
	run(t, 5*time.Minute, "go", "build", "-o", bin, "../../cmd/dynafdb")
	key := filepath.Join(dir, "key")
	secret := make([]byte, 32)
	_, _ = rand.Read(secret)
	if err := os.WriteFile(key, secret, 0o600); err != nil {
		t.Fatal(err)
	}
	store := filepath.Join(dir, "store")
	if err := os.Mkdir(store, 0o755); err != nil {
		t.Fatal(err)
	}

	// Cluster A. A cluster that has lived: its version is far ahead of a
	// new one's.
	a := newCluster(t, "a")
	a.advance(1000000000000)
	sa := newServer(t, bin, a)
	createTables(t, sa)
	w := newWriter(sa.db)
	write := func(n int) {
		t.Helper()
		for range n {
			if err := w.next(ctx); err != nil {
				t.Fatalf("write %d: %v", len(w.log), err)
			}
		}
	}
	write(300)
	if m := metric(t, sa, "dynafdb_fdb_backup_restorable"); m != 0 {
		t.Errorf("dynafdb_fdb_backup_restorable = %v before any backup", m)
	}
	stopAgent := a.agent()
	run(t, time.Minute, tool(t, "fdbbackup"), "start", "-C", a.file, "-d", "file://"+store, "-z", "-s", "10", "--encryption-key-file", key)

	// A moment of the history and an on-demand backup, to restore on B.
	// The writer is idle around the moment: it falls between two writes.
	time.Sleep(1500 * time.Millisecond)
	moment, atMoment := time.Now(), len(w.log)-1
	time.Sleep(1500 * time.Millisecond)
	write(200)
	bk, err := sa.db.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String(orders), BackupName: aws.String("before-the-loss")})
	if err != nil {
		t.Fatal(err)
	}
	atBackup := len(w.log) - 1
	waitFor(t, time.Minute, "on-demand backup", func() bool {
		d, err := sa.db.DescribeBackup(ctx, &dynamodb.DescribeBackupInput{BackupArn: bk.BackupDetails.BackupArn})
		return err == nil && d.BackupDescription.BackupDetails.BackupStatus == ddb.BackupStatusAvailable
	})
	write(200)
	settled := a.version() // everything above is in a backup that restores to here
	waitFor(t, 3*time.Minute, "a backup past the writes so far", func() bool {
		write(5)
		out := run(t, time.Minute, tool(t, "fdbbackup"), "status", "-C", a.file, "--json")
		m := regexp.MustCompile(`"LatestRestorablePoint":\{"Version":(\d+)`).FindStringSubmatch(out)
		if m == nil {
			return false
		}
		v, _ := strconv.ParseInt(m[1], 10, 64)
		return v > settled
	})
	waitFor(t, 30*time.Second, "backup metrics", func() bool { return metric(t, sa, "dynafdb_fdb_backup_restorable") == 1 })
	t.Logf("backup age before the loss: %.0f s", metric(t, sa, "dynafdb_fdb_backup_restorable_age_seconds"))

	// Writes the backup does not hold, which the consumer reads; the loss.
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); {
		write(1)
	}
	onA := shards(t, sa, nil)
	if n, want := drain(t, sa, onA), w.log[len(w.log)-1].records; n != want {
		t.Fatalf("the stream of A holds %d records, want %d", n, want)
	}
	stopAgent()
	a.kill()
	lost := time.Now()
	sa.kill()

	// Cluster B, empty: no server on it before the end of the restore.
	b := newCluster(t, "b")
	stopAgentB := b.agent()
	des, err := filepath.Glob(filepath.Join(store, "backup-*"))
	if err != nil || len(des) != 1 {
		t.Fatalf("backups %v %v", des, err)
	}
	out := run(t, 5*time.Minute, tool(t, "fdbrestore"), "start", "--dest-cluster-file", b.file, "-r", "file://"+des[0], "-w", "--encryption-key-file", key)
	m := regexp.MustCompile(`Restored to version (\d+)`).FindStringSubmatch(out)
	if m == nil {
		t.Fatalf("fdbrestore:\n%s", out)
	}
	stopAgentB()
	restored, _ := strconv.ParseInt(m[1], 10, 64)
	before := b.version()
	b.advance(restored + versionsPerDay)
	sb := newServer(t, bin, b)
	t.Logf("restored to version %d; version of B: %d after the restore, %d once advanced", restored, before, b.version())

	// The tables are the model after one write, both of them.
	gotOrders, gotAudit := scan(t, sb.db, orders, ""), scan(t, sb.db, audit, "")
	k := -1
	for i, s := range slices.Backward(w.log) {
		if s.orders.equal(gotOrders) && s.audit.equal(gotAudit) {
			k = i
			break
		}
	}
	if k < 0 {
		t.Fatalf("the restored tables are not those of any write; against the last: %s", diff(gotOrders, w.log[len(w.log)-1].orders))
	}
	if k < atBackup {
		t.Errorf("restored to write %d, before write %d the backup holds", k, atBackup)
	}
	rpo := time.Duration(0)
	if k+1 < len(w.log) {
		rpo = lost.Sub(w.log[k+1].at)
	}
	t.Logf("write %d of %d; lost: %v of writes; back in service %v after the loss", k, len(w.log)-1, rpo.Round(time.Millisecond), time.Since(lost).Round(time.Millisecond))

	checkIndexes(t, sb, gotOrders)

	// The stream: the same records, up to k.
	onB := shards(t, sb, nil)
	if n, want := drain(t, sb, onB), w.log[k].records; n != want {
		t.Errorf("the stream of B holds %d records, want %d", n, want)
	}
	if len(onA) != len(onB) {
		t.Fatalf("%d shards on A, %d on B", len(onA), len(onB))
	}
	for i, r := range onB {
		if len(r.seen) > len(onA[i].seen) || !slices.Equal(r.seen, onA[i].seen[:len(r.seen)]) {
			t.Errorf("shard %s: the records of B are not the first ones of A", r.id)
		}
	}

	// A token of a transaction that is in the backup: replayed, not applied.
	last := k
	for !isTransaction(last) {
		last--
	}
	if _, err := sb.db.TransactWriteItems(ctx, transaction(last)); err != nil {
		t.Errorf("replay of transaction %d: %v", last, err)
	}
	other := transaction(last)
	other.TransactItems = other.TransactItems[:1]
	var mismatch *ddb.IdempotentParameterMismatchException
	if _, err := sb.db.TransactWriteItems(ctx, other); !errors.As(err, &mismatch) {
		t.Errorf("token of transaction %d with another request: %v, want IdempotentParameterMismatchException", last, err)
	}
	if got := scan(t, sb.db, orders, ""); !got.equal(gotOrders) {
		t.Errorf("the replay changed the table: %s", diff(got, gotOrders))
	}

	// The consumer that had read A to its end misses nothing B writes.
	resumed := shards(t, sb, onA)
	const fresh = 60
	want := map[string]bool{}
	for i := range fresh {
		pk := fmt.Sprintf("after%d", i)
		if _, err := sb.db.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(orders), Item: map[string]ddb.AttributeValue{"pk": str(pk), "sk": num(1)}}); err != nil {
			t.Fatal(err)
		}
		want[pk+"/1"] = true
	}
	drain(t, sb, resumed)
	for _, r := range resumed {
		for _, rec := range r.seen {
			delete(want, strings.Fields(rec)[2])
		}
	}
	if len(want) != 0 {
		t.Errorf("a consumer resumed after the loss misses %d of %d new records", len(want), fresh)
	}

	// The backups of the API, taken on A.
	if _, err := sb.db.RestoreTableToPointInTime(ctx, &dynamodb.RestoreTableToPointInTimeInput{SourceTableName: aws.String(orders),
		TargetTableName: aws.String("at-the-moment"), RestoreDateTime: &moment}); err != nil {
		t.Fatalf("RestoreTableToPointInTime: %v", err)
	}
	if _, err := sb.db.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: bk.BackupDetails.BackupArn,
		TargetTableName: aws.String("from-the-backup")}); err != nil {
		t.Fatalf("RestoreTableFromBackup: %v", err)
	}
	for table, n := range map[string]int{"at-the-moment": atMoment, "from-the-backup": atBackup} {
		active(t, sb, table)
		if got := scan(t, sb.db, table, ""); !got.equal(w.log[n].orders) {
			t.Errorf("%s: %s", table, diff(got, w.log[n].orders))
		}
	}
	if code, body := get(sb.admin + "/readyz"); code != http.StatusOK {
		t.Errorf("/readyz: %d %s", code, body)
	}
}

func createTables(t *testing.T, s *server) {
	t.Helper()
	ctx := context.Background()
	def := func(n string, ty ddb.ScalarAttributeType) ddb.AttributeDefinition {
		return ddb.AttributeDefinition{AttributeName: aws.String(n), AttributeType: ty}
	}
	ks := func(names ...string) []ddb.KeySchemaElement {
		out := []ddb.KeySchemaElement{{AttributeName: aws.String(names[0]), KeyType: ddb.KeyTypeHash}}
		if len(names) > 1 {
			out = append(out, ddb.KeySchemaElement{AttributeName: aws.String(names[1]), KeyType: ddb.KeyTypeRange})
		}
		return out
	}
	all := &ddb.Projection{ProjectionType: ddb.ProjectionTypeAll}
	for _, in := range []*dynamodb.CreateTableInput{
		{TableName: aws.String(orders), BillingMode: ddb.BillingModePayPerRequest, KeySchema: ks("pk", "sk"),
			AttributeDefinitions:   []ddb.AttributeDefinition{def("pk", "S"), def("sk", "N"), def("g", "S"), def("s", "S")},
			GlobalSecondaryIndexes: []ddb.GlobalSecondaryIndex{{IndexName: aws.String("byG"), KeySchema: ks("g", "sk"), Projection: all}},
			LocalSecondaryIndexes:  []ddb.LocalSecondaryIndex{{IndexName: aws.String("byS"), KeySchema: ks("pk", "s"), Projection: all}},
			StreamSpecification:    &ddb.StreamSpecification{StreamEnabled: aws.Bool(true), StreamViewType: ddb.StreamViewTypeNewAndOldImages}},
		{TableName: aws.String(audit), BillingMode: ddb.BillingModePayPerRequest, KeySchema: ks("pk"),
			AttributeDefinitions: []ddb.AttributeDefinition{def("pk", "S")}},
	} {
		if _, err := s.db.CreateTable(ctx, in); err != nil {
			t.Fatal(err)
		}
		active(t, s, *in.TableName)
	}
	if _, err := s.db.UpdateContinuousBackups(ctx, &dynamodb.UpdateContinuousBackupsInput{TableName: aws.String(orders),
		PointInTimeRecoverySpecification: &ddb.PointInTimeRecoverySpecification{PointInTimeRecoveryEnabled: aws.Bool(true)}}); err != nil {
		t.Fatal(err)
	}
}

// checkIndexes compares the indexes with the items that have their keys.
func checkIndexes(t *testing.T, s *server, items state) {
	t.Helper()
	for index, attr := range map[string]string{"byG": "g", "byS": "s"} {
		want := state{}
		for k, it := range items {
			if strings.Contains(";"+it, ";"+attr+"=") {
				want[k] = it
			}
		}
		if got := scan(t, s.db, orders, index); !got.equal(want) {
			t.Errorf("index %s: %s", index, diff(got, want))
		}
	}
}

// metric returns a gauge of the admin listener, -1 when it is absent.
func metric(t *testing.T, s *server, name string) float64 {
	t.Helper()
	_, body := get(s.admin + "/metrics")
	for l := range strings.Lines(body) {
		if f := strings.Fields(l); len(f) == 2 && f[0] == name {
			v, err := strconv.ParseFloat(f[1], 64)
			if err != nil {
				t.Fatal(err)
			}
			return v
		}
	}
	return -1
}
