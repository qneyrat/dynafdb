// Command mrec is the end-to-end convergence checker of MREC global
// tables (P6, package internal/mrec) against real deployments: three
// regions started by scripts/dev-mrec (each its own FoundationDB cluster
// and dynafdb, -mrec-audit).
//
//	go run ./test/mrec -urls http://IP:8260,http://IP:8261,http://IP:8262 -secret S
//	    [-duration 30s] [-writers 4] [-keys 200] [-kill 'scripts/dev-mrec kill 2'] [-restart 'scripts/dev-mrec start-one 2'] [-grace 3s]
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
// Exit status 1 on any difference, on any unexpected answer (see below),
// and when there is nothing to verify: no write acknowledged, no write
// recorded by the audit (regions run without -mrec-audit), or a region
// that acknowledged writes and recorded none. The table is deleted at the
// end.
//
// Answers: success, ConditionalCheckFailedException and
// TransactionCanceledException (the conditional writes and transactions
// that lost) are expected; throttling is counted (the write is not
// retried: the writer goes on with another one). A transport
// error, a timeout or a 5xx counts as "region down" only for the killed
// region, from the -kill command until 3 s (-grace) after it first
// answers again after -restart (a region of several processes, or one
// still recovering, may refuse a few more requests); anywhere else, and
// any other 4xx (a 403 of the inter-region signature, a
// ValidationException, ...), it is a failure.
//
// Pure Go (no FoundationDB): it runs on the host. The stamp format
// (internal/mrec/stamp.go) is decoded here: format 1, HLC (8 bytes),
// flags (1: deleted, 2: service), region. The inter-region signature
// (internal/globaltables/peer.go, dynafdb-region-v2) is computed here too
// (signRequest): main_test.go checks it against the golden vector that
// internal/globaltables checks (sign_golden_test.go).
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
	grace     = flag.Duration("grace", 3*time.Second, "after the restarted region first answers, how long it may still be unavailable")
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

// Answer classes of a client request (classify).
const (
	answerOK          = iota
	answerRefused     // its condition: a conditional write or transaction that lost
	answerThrottled   // retryable throttling
	answerUnavailable // transport error, timeout, 5xx: the region is down
	answerUnexpected  // any other answer (4xx)
)

// classify sorts the answer of a client request (a, err as call returns
// them: err is a transport error of the HTTP client, connection refused or
// reset, timeout).
func classify(a answer, err error) int {
	if err != nil {
		return answerUnavailable
	}
	switch {
	case a.status == http.StatusOK:
		return answerOK
	case a.status >= 500:
		return answerUnavailable
	}
	switch a.errType() {
	case "ConditionalCheckFailedException", "TransactionCanceledException":
		return answerRefused
	case "ThrottlingException", "ProvisionedThroughputExceededException", "RequestLimitExceeded":
		return answerThrottled
	}
	return answerUnexpected
}

// downWindow tracks when the killed region may not answer: from kill
// until grace after back (its first answer after the restart); never
// back, it stays down.
type downWindow struct {
	mu     sync.Mutex
	killed bool
	backAt time.Time
	grace  time.Duration
	now    func() time.Time
}

func (w *downWindow) kill() { w.mu.Lock(); w.killed, w.backAt = true, time.Time{}; w.mu.Unlock() }

func (w *downWindow) back() { w.mu.Lock(); w.backAt = w.now(); w.mu.Unlock() }

func (w *downWindow) down() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.killed && (w.backAt.IsZero() || w.now().Sub(w.backAt) < w.grace)
}

// expected says whether an answer of class c is expected from a region;
// down: the region was in its down window when the request was sent or
// when its answer came.
func expected(c int, down bool) bool {
	return c != answerUnexpected && (c != answerUnavailable || down)
}

// nothingToVerify says why a run cannot be verified ("" when it can):
// acked[i] is the writes region regs[i] acknowledged, recorded[i] the
// audit entries it returned.
func nothingToVerify(regs []string, acked, recorded []int64) string {
	var na, nr int64
	for i := range regs {
		na += acked[i]
		nr += recorded[i]
	}
	switch {
	case na == 0:
		return "no write acknowledged: nothing to verify"
	case nr == 0:
		return "no write recorded by the audit: nothing to verify (run the regions with -mrec-audit)"
	}
	for i, r := range regs {
		if acked[i] > 0 && recorded[i] == 0 {
			return fmt.Sprintf("region %s acknowledged %d writes and its audit records none: run every region with -mrec-audit", r, acked[i])
		}
	}
	return ""
}

// signRequest sets on h the authentication headers of the inter-region
// request op from region from to region to, with body, date (Unix
// seconds) and nonce (32 hex digits): the format of
// internal/globaltables/peer.go (dynafdb-region-v2, its SignHeaders),
// computed here to keep this tool free of the FoundationDB binding.
func signRequest(h http.Header, key []byte, from, to, op, date, nonce string, body []byte) {
	sum := sha256.Sum256(body)
	m := hmac.New(sha256.New, key)
	m.Write([]byte("dynafdb-region-v2\n" + op + "\n" + from + "\n" + to + "\n" + date + "\n" + nonce + "\n" + hex.EncodeToString(sum[:])))
	h.Set("X-Dynafdb-Region", from)
	h.Set("X-Dynafdb-To", to)
	h.Set("X-Dynafdb-Date", date)
	h.Set("X-Dynafdb-Nonce", nonce)
	h.Set("X-Dynafdb-Signature", hex.EncodeToString(m.Sum(nil)))
}

// internal calls the inter-region operation op of region to (at url) as
// region from, a fresh nonce each call (a request is accepted once).
func internal(url, from, to, op string, req, out any) error {
	body, _ := json.Marshal(req)
	var n [16]byte
	if _, err := crand.Read(n[:]); err != nil {
		return err
	}
	hr, _ := http.NewRequest(http.MethodPost, strings.TrimRight(url, "/")+"/dynafdb-internal/v1/"+op, bytes.NewReader(body))
	hr.Header.Set("Content-Type", "application/json")
	signRequest(hr.Header, []byte(*secret), from, to, op, strconv.FormatInt(time.Now().Unix(), 10), hex.EncodeToString(n[:]), body)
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

// dump reads the stamps and items of table in region to (at url), asking
// as region as (another replica region of the table).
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
	var acked, refused, throttled, failed atomic.Int64
	var ackedBy [3]atomic.Int64
	// down: when the killed region (the third) may not answer.
	down := &downWindow{grace: *grace, now: time.Now}
	isDown := func(ri int) bool { return ri == 2 && down.down() }
	var unexpected atomic.Int64
	var samplesMu sync.Mutex
	var samples []string
	bad := func(ri int, op string, a answer, err error) {
		if unexpected.Add(1) <= 5 {
			samplesMu.Lock()
			samples = append(samples, fmt.Sprintf("%s %s: %v %d %s", regs[ri], op, err, a.status, a.raw))
			samplesMu.Unlock()
		}
	}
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
					wasDown := isDown(ri)
					a, err := call(urls[ri], op, body)
					switch c := classify(a, err); {
					case !expected(c, wasDown || isDown(ri)):
						bad(ri, op, a, err)
						time.Sleep(50 * time.Millisecond)
					case c == answerOK:
						acked.Add(1)
						ackedBy[ri].Add(1)
					case c == answerRefused:
						refused.Add(1)
					case c == answerThrottled:
						throttled.Add(1)
						time.Sleep(50 * time.Millisecond)
					default:
						failed.Add(1) // the killed region, down
						time.Sleep(50 * time.Millisecond)
						bad(ri, op, a, err)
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
			a, err := call(urls[0], "PutItem", map[string]any{"TableName": table, "Item": map[string]any{"pk": s(k)}})
			if c := classify(a, err); c != answerOK {
				if c != answerThrottled {
					bad(0, "probe PutItem", a, err)
				}
				time.Sleep(50 * time.Millisecond)
				continue
			}
			ackedBy[0].Add(1)
			start := time.Now()
			var pw sync.WaitGroup
			for ri := 1; ri < 3; ri++ {
				pw.Add(1)
				go func(ri int) {
					defer pw.Done()
					for time.Since(start) < 30*time.Second {
						wasDown := isDown(ri)
						a, err := call(urls[ri], "GetItem", map[string]any{"TableName": table, "Key": map[string]any{"pk": s(k)}})
						switch c := classify(a, err); {
						case !expected(c, wasDown || isDown(ri)) || c == answerRefused:
							bad(ri, "probe GetItem", a, err)
							return
						case c == answerThrottled:
							time.Sleep(2 * time.Millisecond)
							continue
						case c == answerUnavailable:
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
		down.kill()
		run(*killCmd)
		fmt.Printf("%s: region %s killed\n", time.Since(t0).Round(time.Second), regs[2])
		time.Sleep(*duration / 3)
		if *restart != "" {
			run(*restart)
			fmt.Printf("%s: region %s restarted\n", time.Since(t0).Round(time.Second), regs[2])
			back := time.Now()
			for {
				a, err := call(urls[2], "DescribeTable", map[string]any{"TableName": table})
				if err == nil && a.status == 200 {
					break
				}
				if time.Since(back) > 2*time.Minute {
					fatal("region %s does not answer 2 min after its restart: %v %d %s", regs[2], err, a.status, a.raw)
				}
				time.Sleep(100 * time.Millisecond)
			}
			down.back()
			fmt.Printf("%s: region %s answers again (down for %s more at most)\n", time.Since(t0).Round(time.Second), regs[2], *grace)
		}
	}
	wg.Wait()
	end := time.Now()
	fmt.Printf("writes: %d acknowledged, %d refused by their condition, %d throttled, %d failed (region down) in %s\n", acked.Load(), refused.Load(), throttled.Load(), failed.Load(), *duration)
	if n := unexpected.Load(); n > 0 {
		fatal("%d unexpected answers (not a refusal, throttling or the killed region), first ones:\n  %s", n, strings.Join(samples, "\n  "))
	}
	if acked.Load() == 0 {
		fatal("no write acknowledged: nothing to verify")
	}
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
	var ackedN, recorded [3]int64
	for ri := range urls {
		recs := audit(urls[ri], regs[(ri+1)%3], regs[ri], table)
		ackedN[ri], recorded[ri] = ackedBy[ri].Load(), int64(len(recs))
		for _, e := range recs {
			nrec++
			if b, ok := best[string(e.Suffix)]; !ok || decodeStamp(b.Stamp).less(decodeStamp(e.Stamp)) {
				best[string(e.Suffix)] = e
			}
		}
	}
	if why := nothingToVerify(regs, ackedN[:], recorded[:]); why != "" {
		fatal("%s", why)
	}
	wrong := 0
	for k, e := range best {
		st := decodeStamp(e.Stamp)
		got, ok := states[0][k]
		switch {
		case st.deleted:
			if ok && got.item != "" {
				wrong++
			}
		case !ok || got.st != st || got.item != string(e.Item):
			wrong++
		}
	}
	// Every item was written somewhere: an item without any recorded write
	// means a region's audit is missing.
	unrecorded := 0
	for k, v := range states[0] {
		if _, ok := best[k]; !ok && v.item != "" {
			unrecorded++
		}
	}
	if wrong > 0 {
		fatal("%d keys do not hold their write of greatest stamp", wrong)
	}
	if unrecorded > 0 {
		fatal("%d items have no recorded write (a region without -mrec-audit?)", unrecorded)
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
