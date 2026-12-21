package server_test

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestHotKeyContention sends concurrent UpdateItem ADD requests on one
// item, on a table with a GSI and a stream (more keys per transaction),
// through HTTP: every request answers 200 (no 500, no 503 with the
// default budget), the counter is exact (conditional writes go through
// D11 markers), and the latency distribution is logged.
func TestHotKeyContention(t *testing.T) {
	if testing.Short() {
		t.Skip("contention test")
	}
	e := newSeamEnv(t)
	if st, b := ddbPost(t, e.url, "CreateTable", `{"TableName":"hot","BillingMode":"PAY_PER_REQUEST",
 "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],
 "GlobalSecondaryIndexes":[{"IndexName":"gix","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}],
 "StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_AND_OLD_IMAGES"}}`); st != 200 {
		t.Fatalf("create: %d %s", st, b)
	}
	const clients, each = 32, 20
	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		lats   []time.Duration
		status = map[int]int{}
	)
	start := time.Now()
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				s := time.Now()
				st, b := ddbPost(t, e.url, "UpdateItem", fmt.Sprintf(`{"TableName":"hot","Key":{"pk":{"S":"k"}},
 "UpdateExpression":"ADD n :one SET g = :g","ExpressionAttributeValues":{":one":{"N":"1"},":g":{"S":"G%d"}}}`, c%4))
				l := time.Since(s)
				mu.Lock()
				status[st]++
				lats = append(lats, l)
				mu.Unlock()
				if st != 200 {
					t.Errorf("UpdateItem: %d %s", st, b)
				}
			}
		}(c)
	}
	wg.Wait()
	total := time.Since(start)
	_, b := ddbPost(t, e.url, "GetItem", `{"TableName":"hot","Key":{"pk":{"S":"k"}},"ConsistentRead":true}`)
	if !strings.Contains(b, fmt.Sprintf(`"n":{"N":"%d"}`, clients*each)) {
		t.Fatalf("item %s, want n = %d", b, clients*each)
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	q := func(p float64) time.Duration { return lats[int(p*float64(len(lats)-1))].Round(time.Millisecond) }
	s := e.db.Stats().Snapshot()
	t.Logf("%d clients x %d UpdateItem on one item (GSI + stream): %s, %.0f/s, statuses %v; p50 %s p90 %s p99 %s max %s; conflicts %d, fresh transactions %d, spent budgets %d",
		clients, each, total.Round(time.Millisecond), float64(clients*each)/total.Seconds(), status,
		q(0.5), q(0.9), q(0.99), lats[len(lats)-1].Round(time.Millisecond), s.Conflicts, s.Restarts, s.Exhausted)
}
