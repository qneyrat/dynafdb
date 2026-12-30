package streams_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/servicetest"
	"github.com/qneyrat/dynafdb/internal/streams"
)

type oracleStep struct {
	Svc      string            `json:"svc"`
	Op       string            `json:"op"`
	Req      any               `json:"req"`
	Save     map[string]string `json:"save"`
	Check    bool              `json:"check"`
	Status   int               `json:"status"`
	Response any               `json:"response"`
}

var varRe = regexp.MustCompile(`\$\{(\w+)\}`)

func subst(v any, env map[string]any) any {
	switch x := v.(type) {
	case string:
		if m := varRe.FindStringSubmatch(x); m != nil && m[0] == x {
			return env[m[1]]
		}
		return varRe.ReplaceAllStringFunc(x, func(s string) string { return fmt.Sprint(env[s[2:len(s)-1]]) })
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = subst(e, env)
		}
		return out
	case map[string]any:
		out := map[string]any{}
		for k, e := range x {
			out[k] = subst(e, env)
		}
		return out
	}
	return v
}

func getPath(doc any, path string) any {
	for _, p := range strings.Split(path, ".") {
		switch d := doc.(type) {
		case map[string]any:
			doc = d[p]
		case []any:
			i, err := strconv.Atoi(p)
			if err != nil || i >= len(d) {
				return nil
			}
			doc = d[i]
		default:
			return nil
		}
	}
	return doc
}

// normalizer replaces the values that differ between two runs by stable
// placeholders: stream labels and shard IDs by their order of first
// appearance, sequence numbers, iterators, event IDs and times by a
// constant. Error bodies keep their type and message ("Message" for
// DynamoDB Local, "message" for us; absent is empty).
type normalizer struct {
	labels, shards map[string]string
}

var (
	labelRe = regexp.MustCompile(`\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}`)
	shardRe = regexp.MustCompile(`shardId-\d{20}-[0-9a-f]{8}`)
)

func newNormalizer() *normalizer {
	return &normalizer{labels: map[string]string{}, shards: map[string]string{}}
}

func (n *normalizer) str(s string) string {
	s = labelRe.ReplaceAllStringFunc(s, func(l string) string {
		if _, ok := n.labels[l]; !ok {
			n.labels[l] = fmt.Sprintf("<label%d>", len(n.labels))
		}
		return n.labels[l]
	})
	return shardRe.ReplaceAllStringFunc(s, func(id string) string {
		if _, ok := n.shards[id]; !ok {
			n.shards[id] = fmt.Sprintf("<shard%d>", len(n.shards))
		}
		return n.shards[id]
	})
}

func (n *normalizer) value(v any) any {
	switch x := v.(type) {
	case string:
		return n.str(x)
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = n.value(e)
		}
		return out
	case map[string]any:
		if t, ok := x["__type"]; ok {
			msg, _ := x["message"].(string)
			if m, ok := x["Message"].(string); ok {
				msg = m
			}
			return map[string]any{"__type": t, "message": n.str(msg)}
		}
		out := map[string]any{}
		for k, e := range x {
			switch k {
			case "SequenceNumber", "StartingSequenceNumber", "EndingSequenceNumber":
				out[k] = "SEQ"
			case "ShardIterator", "NextShardIterator":
				out[k] = "IT"
			case "eventID":
				out[k] = "ID"
			case "ApproximateCreationDateTime", "CreationRequestDateTime":
				out[k] = "T"
			case "SS", "NS", "BS":
				// DynamoDB Local returns sets sorted; we keep the order
				// of the request (package types).
				l, _ := e.([]any)
				ss := make([]string, len(l))
				for i, x := range l {
					ss[i] = fmt.Sprint(x)
				}
				sort.Strings(ss)
				out[k] = ss
			default:
				out[k] = n.value(e)
			}
		}
		return out
	}
	return v
}

type rawClient struct {
	t   *testing.T
	url string
}

func (c rawClient) call(svc, op string, body any) (int, any) {
	c.t.Helper()
	target := "DynamoDB_20120810."
	if svc == "streams" {
		target = "DynamoDBStreams_20120810."
	}
	b, err := json.Marshal(body)
	if err != nil {
		c.t.Fatal(err)
	}
	req, _ := http.NewRequest("POST", c.url, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", target+op)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		c.t.Fatalf("%s: bad JSON %q", op, raw)
	}
	return resp.StatusCode, out
}

// servicePages are the ListStreams pages of oracle.json that the service
// answers with other streams than DynamoDB Local: newest first, and a
// LastEvaluatedStreamArn on every full page (ExtendDB suite,
// tests/python/test_stream_disable_fold.py). Labels, then the label of
// LastEvaluatedStreamArn.
var servicePages = map[int][]string{
	25:  {"<label0>", "<label0>"},
	109: {"<label1>", "<label1>"},
	110: {"<label0>", "<label0>"},
}

// streamPage is a ListStreams page in the form of servicePages.
func streamPage(resp any) []string {
	var out []string
	list, _ := getPath(resp, "Streams").([]any)
	for _, s := range list {
		out = append(out, getPath(s, "StreamLabel").(string))
	}
	last, _ := getPath(resp, "LastEvaluatedStreamArn").(string)
	return append(out, last[strings.LastIndexByte(last, '/')+1:])
}

// TestOracle replays testdata/oracle.json (DynamoDB Local, one shard per
// stream) against a server with one shard per generation.
func TestOracle(t *testing.T) {
	raw, err := os.ReadFile("testdata/oracle.json")
	if err != nil {
		t.Fatal(err)
	}
	var steps []oracleStep
	if err := json.Unmarshal(raw, &steps); err != nil {
		t.Fatal(err)
	}
	e := newServer(t, catalog.Config{Region: "ddblocal", Account: "000000000000"}, streams.Config{Shards: 1})
	c := rawClient{t, e.url}
	env := map[string]any{}
	nLocal, nOurs := newNormalizer(), newNormalizer()
	service := servicetest.Load(t, "oracle")
	checked := 0
	for i, st := range steps {
		status, resp := c.call(st.Svc, st.Op, subst(st.Req, env))
		for name, path := range st.Save {
			env[name] = getPath(resp, path)
		}
		checkSeqOrder(t, i, resp)
		if !st.Check {
			continue
		}
		checked++
		want, got := nLocal.value(st.Response), nOurs.value(resp)
		if diff, done := service.Check(fmt.Sprintf("step %d %s", i, st.Op), stepAnswer(st.Status, want), stepAnswer(status, got)); done {
			if diff != "" {
				t.Errorf("step %d %s %s:\n%s", i, st.Op, trunc(fmt.Sprint(st.Req)), diff)
			}
			continue
		}
		if page := servicePages[i]; page != nil {
			if reflect.DeepEqual(want, got) || !reflect.DeepEqual(streamPage(got), page) {
				t.Errorf("step %d: page %v, want %v and not Local's answer", i, streamPage(got), page)
			}
			continue
		}
		if status != st.Status || !reflect.DeepEqual(want, got) {
			wj, _ := json.Marshal(want)
			gj, _ := json.Marshal(got)
			t.Errorf("step %d %s %s:\n got %d %s\nwant %d %s", i, st.Op, trunc(fmt.Sprint(st.Req)), status, trunc(string(gj)), st.Status, trunc(string(wj)))
		}
	}
	if checked < 90 {
		t.Fatalf("only %d steps checked", checked)
	}
}

// stepAnswer is a normalized response as the overrides of package servicetest record it.
func stepAnswer(status int, resp any) servicetest.Answer {
	if status == 200 {
		return servicetest.Answer{}
	}
	m, _ := resp.(map[string]any)
	typ, _ := m["__type"].(string)
	msg, ok := m["message"].(string)
	if !ok {
		msg, _ = m["Message"].(string)
	}
	return servicetest.Answer{Type: typ[strings.LastIndexByte(typ, '#')+1:], Message: msg}
}

// checkSeqOrder checks that the records of a GetRecords page have
// increasing sequence numbers of SeqDigits digits.
func checkSeqOrder(t *testing.T, step int, resp any) {
	recs, _ := getPath(resp, "Records").([]any)
	prev := ""
	for _, r := range recs {
		seq, _ := getPath(r, "dynamodb.SequenceNumber").(string)
		if len(seq) != streams.SeqDigits || seq <= prev {
			t.Errorf("step %d: sequence number %q after %q", step, seq, prev)
		}
		prev = seq
	}
}

func trunc(s string) string {
	if len(s) > 1500 {
		return s[:1500] + "..."
	}
	return s
}
