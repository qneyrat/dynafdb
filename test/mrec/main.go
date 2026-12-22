// Command mrec is the end-to-end convergence checker of MREC global
// tables (P6, package internal/mrec) against real deployments: three
// regions started by scripts/dev-mrec (each its own FoundationDB cluster
// and dynafdb, -mrec-audit).
//
//	go run ./test/mrec -urls http://IP:8260,http://IP:8261,http://IP:8262 -secret S
//	    [-duration 30s] [-writers 4] [-keys 200] [-kill 'scripts/dev-mrec kill 2'] [-restart 'scripts/dev-mrec start-one 2']
//
// Steps: a table created in the first region gets replicas in the two
// others (UpdateTable ReplicaUpdates); writers in every region make
// conflicting writes (PutItem, UpdateItem counters, DeleteItem and
// recreations, conditional PutItem attribute_not_exists, two-item
// TransactWriteItems) on a small key space for -duration; with -kill, the
// third region's process is killed a third of the way and restarted
// (-restart) at two thirds (a region down, then back: it catches up both
// ways). Meanwhile a probe writes a fresh key in the first region every
// 50 ms and measures when the other regions first read it (eventually
// consistent GetItem polled every 2 ms): the replication delay seen by a
// client. Then the writes stop and the checker waits until every region
// holds the same items with the same stamps (inter-region dump operation,
// signed with the group secret), and checks that each item is the write of
// greatest stamp among all the writes recorded by every region (audit).
// Exit status 1 on any difference. The table is deleted at the end.
//
// Pure Go (no FoundationDB): it runs on the host. The stamp format
// (internal/mrec/stamp.go) is decoded here: format 1, HLC (8 bytes),
// flags (1: deleted, 2: service), region.
package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	crand "crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	urlsFlag  = flag.String("urls", "", "endpoints of the three regions, comma-separated (first: where the table is created)")
	regsFlag  = flag.String("regions", "us-east-1,eu-west-1,ap-northeast-1", "their region names")
	secret    = flag.String("secret", "", "inter-region secret of the group (dev-mrec: /tmp/dynafdb-mrec-<base>.secret in the container)")
	duration  = flag.Duration("duration", 30*time.Second, "duration of the writes")
	writers   = flag.Int("writers", 4, "writers per region")
	nkeys     = flag.Int("keys", 200, "key space of the conflicting writes")
	killCmd   = flag.String("kill", "", "shell command run at a third of the writes (kill a region)")
	restart   = flag.String("restart", "", "shell command run at two thirds (restart it)")
	tableFlag = flag.String("table", "", "table name (default mrec-check-<time>)")
	keep      = flag.Bool("keep", false, "keep the table")
)

// hc keeps one idle connection per concurrent caller and region: with the
// default two per host, the writers opened a new connection for most
// requests and exhausted the host's ephemeral ports after about 25 s
// ("connect: can't assign requested address", counted as failed writes
// although every region was up; seen by the P6 verification).
var hc = &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{
	Proxy: http.ProxyFromEnvironment, MaxIdleConns: 256, MaxIdleConnsPerHost: 64, IdleConnTimeout: 90 * time.Second}}

type answer struct {
	status int
	body   map[string]any
	raw    string
}

func (a answer) errType() string {
	t, _ := a.body["__type"].(string)
	if i := strings.LastIndexByte(t, '#'); i >= 0 {
		t = t[i+1:]
	}
	return t
}

// call sends a DynamoDB request (fake SigV4 header: the servers run with
// -auth signed or none).
func call(url, op string, body any) (answer, error) {
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+op)
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=mrec/20261222/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=0")
	r, err := hc.Do(req)
	if err != nil {
		return answer{}, err
	}
	defer r.Body.Close()
	raw, _ := io.ReadAll(r.Body)
	a := answer{status: r.StatusCode, raw: string(raw)}
	_ = json.Unmarshal(raw, &a.body)
	return a, nil
}

func must(url, op string, body any) answer {
	a, err := call(url, op, body)
	if err != nil || a.status != 200 {
		fatal("%s %s: %v %d %s", url, op, err, a.status, a.raw)
	}
	return a
}

func fatal(f string, args ...any) {
	fmt.Fprintf(os.Stderr, "FAIL: "+f+"\n", args...)
	os.Exit(1)
}

// internal calls an inter-region operation of the group (HMAC of
// internal/globaltables/peer.go) as region from, on region to.
func internal(url, from, to, op string, req, out any) error {
	body, _ := json.Marshal(req)
	date := strconv.FormatInt(time.Now().Unix(), 10)
	var nb [16]byte
	_, _ = crand.Read(nb[:])
	nonce := hex.EncodeToString(nb[:])
	h := sha256.Sum256(body)
	m := hmac.New(sha256.New, []byte(*secret))
	m.Write([]byte("dynafdb-region-v2\n" + op + "\n" + from + "\n" + to + "\n" + date + "\n" + nonce + "\n" + hex.EncodeToString(h[:])))
	hr, _ := http.NewRequest(http.MethodPost, strings.TrimRight(url, "/")+"/dynafdb-internal/v1/"+op, bytes.NewReader(body))
	hr.Header.Set("X-Dynafdb-Region", from)
	hr.Header.Set("X-Dynafdb-To", to)
	hr.Header.Set("X-Dynafdb-Date", date)
	hr.Header.Set("X-Dynafdb-Nonce", nonce)
	hr.Header.Set("X-Dynafdb-Signature", hex.EncodeToString(m.Sum(nil)))
	r, err := hc.Do(hr)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	if r.StatusCode != 200 {
		return fmt.Errorf("%s: %d %s", op, r.StatusCode, b)
	}
	return json.Unmarshal(b, out)
}

type stamp struct {
	hlc     uint64
	region  string
	deleted bool
}

func decodeStamp(b []byte) stamp {
	if len(b) < 10 || b[0] != 1 {
		fatal("bad stamp %x", b)
	}
	return stamp{hlc: binary.BigEndian.Uint64(b[1:9]), deleted: b[9]&1 != 0, region: string(b[10:])}
}

func (s stamp) less(o stamp) bool {
	if s.hlc != o.hlc {
		return s.hlc < o.hlc
	}
	return s.region < o.region
}

type entry struct {
	Suffix []byte `json:"suffix"`
	Key    []byte `json:"k"`
	Item   []byte `json:"i,omitempty"`
	Stamp  []byte `json:"s"`
}

type dumpResp struct {
	Entries []entry `json:"entries"`
	Next    []byte  `json:"next,omitempty"`
}

type version struct {
	st   stamp
	item string // encoded item ("" when deleted)
}

// dump reads the stamps and items of table in region to.
func dump(url, as, to, table string) map[string]version {
	out := map[string]version{}
	var after []byte
	for {
		var d dumpResp
		if err := internal(url, as, to, "mrec-dump", map[string]any{"table": table, "after": after, "limit": 1000}, &d); err != nil {
			fatal("dump: %v", err)
		}
		for _, e := range d.Entries {
			out[string(e.Suffix)] = version{st: decodeStamp(e.Stamp), item: string(e.Item)}
		}
		if d.Next == nil {
			return out
		}
		after = d.Next
	}
}

func audit(url, as, to, table string) []entry {
	var d dumpResp
	if err := internal(url, as, to, "mrec-dump", map[string]any{"table": table, "audit": true}, &d); err != nil {
		fatal("audit: %v", err)
	}
	return d.Entries
}

func diff(a, b map[string]version) int {
	n := 0
	for k, x := range a {
		y, ok := b[k]
		if !ok {
			if x.item != "" {
				n++
			}
			continue
		}
		if x.st != y.st || x.item != y.item {
			n++
		}
	}
	for k, y := range b {
		if _, ok := a[k]; !ok && y.item != "" {
			n++
		}
	}
	return n
}

func s(v string) map[string]any { return map[string]any{"S": v} }

func pct(xs []time.Duration, p float64) time.Duration {
	if len(xs) == 0 {
		return 0
	}
	sort.Slice(xs, func(i, j int) bool { return xs[i] < xs[j] })
	return xs[min(len(xs)-1, int(float64(len(xs))*p))]
}

func main() {
	flag.Parse()
	urls := strings.Split(*urlsFlag, ",")
	regs := strings.Split(*regsFlag, ",")
	if len(urls) != 3 || len(regs) != 3 || *secret == "" {
		fatal("need -urls (3), -regions (3) and -secret")
	}
	table := *tableFlag
	if table == "" {
		table = fmt.Sprintf("mrec-check-%d", time.Now().Unix())
	}
	must(urls[0], "CreateTable", map[string]any{"TableName": table, "BillingMode": "PAY_PER_REQUEST",
		"AttributeDefinitions": []any{map[string]any{"AttributeName": "pk", "AttributeType": "S"}},
		"KeySchema":            []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}}})
	if !*keep {
		defer func() {
			_, _ = call(urls[0], "UpdateTable", map[string]any{"TableName": table, "ReplicaUpdates": []any{
				map[string]any{"Delete": map[string]any{"RegionName": regs[1]}}, map[string]any{"Delete": map[string]any{"RegionName": regs[2]}}}})
			deadline := time.Now().Add(60 * time.Second)
			for time.Now().Before(deadline) {
				a, err := call(urls[0], "DeleteTable", map[string]any{"TableName": table})
				if err == nil && (a.status == 200 || a.errType() == "ResourceNotFoundException") {
					return
				}
				time.Sleep(500 * time.Millisecond)
			}
		}()
	}
	t0 := time.Now()
	must(urls[0], "UpdateTable", map[string]any{"TableName": table, "ReplicaUpdates": []any{
		map[string]any{"Create": map[string]any{"RegionName": regs[1]}}, map[string]any{"Create": map[string]any{"RegionName": regs[2]}}}})
	for {
		ok := true
		for _, u := range urls {
			a, err := call(u, "DescribeTable", map[string]any{"TableName": table})
			if err != nil || a.status != 200 {
				ok = false
				break
			}
			if path(a.body, "Table", "TableStatus") != "ACTIVE" {
				ok = false
			}
			rs, _ := path(a.body, "Table", "Replicas").([]any)
			if len(rs) != 3 {
				ok = false
			}
			for _, r := range rs {
				if r.(map[string]any)["ReplicaStatus"] != "ACTIVE" {
					ok = false
				}
			}
		}
		if ok {
			break
		}
		if time.Since(t0) > 2*time.Minute {
			fatal("replicas not ACTIVE after 2 min")
		}
		time.Sleep(100 * time.Millisecond)
	}
	fmt.Printf("table %s: 3 replicas ACTIVE in %s\n", table, time.Since(t0).Round(time.Millisecond))

	ctx, stop := context.WithTimeout(context.Background(), *duration)
	defer stop()
	var wg sync.WaitGroup
	var acked, refused, failed atomic.Int64
	for ri := range urls {
		for w := 0; w < *writers; w++ {
			wg.Add(1)
			go func(ri, w int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(int64(ri*100 + w)))
				for i := 0; ctx.Err() == nil; i++ {
					k := "k" + strconv.Itoa(rng.Intn(*nkeys))
					tag := fmt.Sprintf("%s-%d-%d", regs[ri], w, i)
					var op string
					var body map[string]any
					switch x := rng.Intn(10); {
					case x < 4:
						op, body = "PutItem", map[string]any{"TableName": table, "Item": map[string]any{"pk": s(k), "w": s(tag)}}
					case x < 6:
						op, body = "UpdateItem", map[string]any{"TableName": table, "Key": map[string]any{"pk": s(k)},
							"UpdateExpression": "SET w = :w ADD c :one", "ExpressionAttributeValues": map[string]any{":w": s(tag), ":one": map[string]any{"N": "1"}}}
					case x < 8:
						op, body = "DeleteItem", map[string]any{"TableName": table, "Key": map[string]any{"pk": s(k)}}
					case x < 9:
						op, body = "PutItem", map[string]any{"TableName": table, "Item": map[string]any{"pk": s(k), "w": s(tag), "new": s("y")},
							"ConditionExpression": "attribute_not_exists(pk)"}
					default:
						k2 := "k" + strconv.Itoa(rng.Intn(*nkeys))
						if k2 == k {
							k2 += "x"
						}
						op, body = "TransactWriteItems", map[string]any{"TransactItems": []any{
							map[string]any{"Put": map[string]any{"TableName": table, "Item": map[string]any{"pk": s(k), "w": s(tag)}}},
							map[string]any{"Put": map[string]any{"TableName": table, "Item": map[string]any{"pk": s(k2), "w": s(tag)}}}}}
					}
					a, err := call(urls[ri], op, body)
					switch {
					case err == nil && a.status == 200:
						acked.Add(1)
					case err == nil && (a.errType() == "ConditionalCheckFailedException" || a.errType() == "TransactionCanceledException"):
						refused.Add(1)
					default:
						failed.Add(1) // the killed region
						time.Sleep(50 * time.Millisecond)
					}
				}
			}(ri, w)
		}
	}
	// Probe: a fresh key in the first region, first read in the others.
	lat := map[int][]time.Duration{}
	var latMu sync.Mutex
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ctx.Err() == nil; i++ {
			k := fmt.Sprintf("probe-%d", i)
			if _, err := call(urls[0], "PutItem", map[string]any{"TableName": table, "Item": map[string]any{"pk": s(k)}}); err != nil {
				continue
			}
			start := time.Now()
			var pw sync.WaitGroup
			for ri := 1; ri < 3; ri++ {
				pw.Add(1)
				go func(ri int) {
					defer pw.Done()
					for time.Since(start) < 30*time.Second {
						a, err := call(urls[ri], "GetItem", map[string]any{"TableName": table, "Key": map[string]any{"pk": s(k)}})
						if err != nil || a.status != 200 {
							return // region down
						}
						if a.body["Item"] != nil {
							latMu.Lock()
							lat[ri] = append(lat[ri], time.Since(start))
							latMu.Unlock()
							return
						}
						time.Sleep(2 * time.Millisecond)
					}
				}(ri)
			}
			pw.Wait()
			time.Sleep(50 * time.Millisecond)
		}
	}()
	if *killCmd != "" {
		time.Sleep(*duration / 3)
		run(*killCmd)
		fmt.Printf("%s: region %s killed\n", time.Since(t0).Round(time.Second), regs[2])
		time.Sleep(*duration / 3)
		if *restart != "" {
			run(*restart)
			fmt.Printf("%s: region %s restarted\n", time.Since(t0).Round(time.Second), regs[2])
		}
	}
	wg.Wait()
	end := time.Now()
	fmt.Printf("writes: %d acknowledged, %d refused by their condition, %d failed (region down) in %s\n", acked.Load(), refused.Load(), failed.Load(), *duration)
	for ri := 1; ri < 3; ri++ {
		l := lat[ri]
		fmt.Printf("probe %s -> %s: %d probes, first read after p50 %s, p99 %s, max %s\n", regs[0], regs[ri], len(l),
			pct(l, 0.5).Round(100*time.Microsecond), pct(l, 0.99).Round(100*time.Microsecond), pct(l, 1).Round(100*time.Microsecond))
	}

	// Convergence.
	var states []map[string]version
	for {
		states = states[:0]
		for ri := range urls {
			states = append(states, dump(urls[ri], regs[(ri+1)%3], regs[ri], table))
		}
		d := diff(states[0], states[1]) + diff(states[0], states[2])
		if d == 0 {
			break
		}
		if time.Since(end) > 3*time.Minute {
			fatal("no convergence after 3 min: %d differences", d)
		}
		time.Sleep(200 * time.Millisecond)
	}
	fmt.Printf("converged %s after the last write: %d keys, identical stamps and items in the 3 regions\n", time.Since(end).Round(time.Millisecond), len(states[0]))
	best := map[string]entry{}
	nrec := 0
	for ri := range urls {
		for _, e := range audit(urls[ri], regs[(ri+1)%3], regs[ri], table) {
			nrec++
			if b, ok := best[string(e.Suffix)]; !ok || decodeStamp(b.Stamp).less(decodeStamp(e.Stamp)) {
				best[string(e.Suffix)] = e
			}
		}
	}
	bad := 0
	for k, e := range best {
		st := decodeStamp(e.Stamp)
		got, ok := states[0][k]
		switch {
		case st.deleted:
			if ok && got.item != "" {
				bad++
			}
		case !ok || got.st != st || got.item != string(e.Item):
			bad++
		}
	}
	if bad > 0 {
		fatal("%d keys do not hold their write of greatest stamp", bad)
	}
	fmt.Printf("LWW: %d writes recorded in the 3 regions, each of the %d keys holds its write of greatest stamp\n", nrec, len(best))
}

func path(m map[string]any, ks ...string) any {
	var cur any = m
	for _, k := range ks {
		mm, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = mm[k]
	}
	return cur
}

func run(cmd string) {
	c := exec.Command("sh", "-c", cmd)
	c.Stdout, c.Stderr = os.Stderr, os.Stderr
	if err := c.Run(); err != nil {
		fatal("%s: %v", cmd, err)
	}
}
