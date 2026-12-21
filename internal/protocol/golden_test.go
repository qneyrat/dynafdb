// Package protocol tests: replay of the pre-authentication cases recorded on
// the real endpoint, and comparison of error shapes with DynamoDB Local.
package protocol

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"hash/crc32"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/sigv4"
)

type preauthCase struct {
	Name       string  `json:"name"`
	Ep         string  `json:"ep"`
	Method     string  `json:"method"`
	Path       string  `json:"path"`
	CType      *string `json:"ctype"`
	Target     *string `json:"target"`
	BodyB64    string  `json:"body_b64"`
	BodyRepeat *struct {
		Prefix string `json:"prefix"`
		Char   string `json:"char"`
		Count  int    `json:"count"`
		Suffix string `json:"suffix"`
	} `json:"body_repeat"`
	Status       int     `json:"status"`
	RespCT       *string `json:"resp_content_type"`
	RespHasCRC   bool    `json:"resp_has_crc32"`
	RespHasReqID bool    `json:"resp_has_request_id"`
	RespBody     *string `json:"resp_body"`
	// Headers are extra [name, value] pairs, added in order (duplicates
	// allowed).
	Headers       [][2]string `json:"headers"`
	streamsTarget bool
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// goldenServer has authentication on (no key known) and the two operations
// the golden cases target.
func goldenServer() *Server {
	s := NewServer(Config{Auth: &sigv4.Verifier{Store: sigv4.StaticStore{}}, Logger: quietLogger()})
	ok := func(context.Context, *Request) (any, error) { return map[string]any{"TableNames": []string{}}, nil }
	s.Register("DynamoDB_20120810.ListTables", ok)
	s.Register("DynamoDBStreams_20120810.ListStreams", ok)
	return s
}

// preauthDivergences are the real-endpoint cases we deliberately do not
// follow.
var preauthDivergences = map[string]string{
	// One dynafdb endpoint serves both APIs (SDK clients of DynamoDB and
	// DynamoDB Streams are pointed at the same URL); the real hosts each
	// answer UnknownOperationException to the other API's targets.
	"target_streams_on_ddb": "one endpoint serves both APIs",
	"target_ddb_on_streams": "one endpoint serves both APIs",
	// The real front end rejects a lower-case method with an HTML 400 of its
	// own; no client sends one.
	"method_lower_post": "front-end proxy answer",
	// /health is answered like the dynamodb host (200, empty); the streams
	// host answers 404 "<UnknownOperationException/>".
	"get_health_streams": "one endpoint serves both APIs",
}

func TestRealPreauthGolden(t *testing.T) {
	for _, f := range []string{"testdata/real_preauth.json", "testdata/real_preauth_adv.json"} {
		t.Run(strings.TrimSuffix(strings.TrimPrefix(f, "testdata/"), ".json"), func(t *testing.T) { replayPreauth(t, f) })
	}
}

func replayPreauth(t *testing.T, file string) {
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var golden struct {
		Cases []preauthCase `json:"cases"`
	}
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatal(err)
	}
	hosts := map[string]string{"ddb": "dynamodb.us-east-1.amazonaws.com", "streams": "streams.dynamodb.us-east-1.amazonaws.com"}
	srv := goldenServer()
	for _, c := range golden.Cases {
		t.Run(c.Name, func(t *testing.T) {
			if why, ok := preauthDivergences[c.Name]; ok {
				t.Skip("deliberate divergence: " + why)
			}
			var body []byte
			if c.BodyRepeat != nil {
				body = []byte(c.BodyRepeat.Prefix + strings.Repeat(c.BodyRepeat.Char, c.BodyRepeat.Count) + c.BodyRepeat.Suffix)
			} else {
				body, _ = base64.StdEncoding.DecodeString(c.BodyB64)
			}
			r := httptest.NewRequest(c.Method, "https://"+hosts[c.Ep]+c.Path, bytes.NewReader(body))
			if c.CType != nil {
				r.Header.Set("Content-Type", *c.CType)
			}
			if c.Target != nil {
				r.Header.Set("X-Amz-Target", *c.Target)
			}
			for _, h := range c.Headers {
				r.Header.Add(h[0], h[1])
			}
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, r)
			res := w.Result()
			got, _ := io.ReadAll(res.Body)

			if res.StatusCode != c.Status {
				t.Fatalf("status = %d, want %d (body %s)", res.StatusCode, c.Status, got)
			}
			wantCT := ""
			if c.RespCT != nil {
				wantCT = *c.RespCT
			}
			if ct := res.Header.Get("Content-Type"); ct != wantCT {
				t.Errorf("Content-Type = %q, want %q", ct, wantCT)
			}
			if has := res.Header.Get("x-amz-crc32") != ""; has != c.RespHasCRC {
				t.Errorf("x-amz-crc32 present = %v, want %v", has, c.RespHasCRC)
			}
			if c.RespHasCRC {
				if crc := res.Header.Get("x-amz-crc32"); crc != strconv.FormatUint(uint64(crc32.ChecksumIEEE(got)), 10) {
					t.Errorf("bad crc32 %s", crc)
				}
			}
			if res.Header.Get("x-amzn-RequestId") == "" {
				t.Errorf("no request id")
			}
			if c.RespBody == nil {
				return
			}
			want := *c.RespBody
			if strings.HasPrefix(want, "{") {
				var a, b any
				_ = json.Unmarshal(got, &a)
				_ = json.Unmarshal([]byte(want), &b)
				if !reflect.DeepEqual(a, b) {
					t.Errorf("body = %s\nwant   %s", got, want)
				}
			} else if string(got) != want {
				t.Errorf("body = %q\nwant   %q", got, want)
			}
		})
	}
}

// TestLocalErrorShapes builds each error DynamoDB Local returned with our
// constructors and compares the JSON, after mapping Local's "Message" key
// and namespaces to the real ones (see doc.go).
func TestLocalErrorShapes(t *testing.T) {
	raw, err := os.ReadFile("testdata/local_errors.json")
	if err != nil {
		t.Fatal(err)
	}
	var golden struct {
		Cases map[string]struct {
			Status int            `json:"status"`
			Body   map[string]any `json:"body"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatal(err)
	}
	msg := func(name string) string { m, _ := golden.Cases[name].Body["Message"].(string); return m }
	item := func(name string) any {
		b, _ := json.Marshal(golden.Cases[name].Body["Item"])
		return json.RawMessage(b)
	}
	reasons := func(name string) []CancellationReason {
		var out []CancellationReason
		for _, r := range golden.Cases[name].Body["CancellationReasons"].([]any) {
			m := r.(map[string]any)
			cr := CancellationReason{Code: m["Code"].(string)}
			if s, ok := m["Message"].(string); ok {
				cr.Message = s
			}
			if it, ok := m["Item"]; ok {
				b, _ := json.Marshal(it)
				cr.Item = json.RawMessage(b)
			}
			out = append(out, cr)
		}
		return out
	}
	build := map[string]*Error{
		"limit_zero":                   NewValidationException(msg("limit_zero")),
		"tablename_short":              NewValidationException(msg("tablename_short")),
		"null_field":                   NewValidationException(msg("null_field")),
		"validation_item":              NewValidationException(msg("validation_item")),
		"streams_get_records_bad_iter": NewValidationException(msg("streams_get_records_bad_iter")),
		"streams_bad_seq":              NewValidationException(msg("streams_bad_seq")),
		"describe_missing":             NewResourceNotFoundException(msg("describe_missing")),
		"streams_describe_missing":     NewResourceNotFoundException(msg("streams_describe_missing")),
		"streams_shard_missing":        NewResourceNotFoundException(msg("streams_shard_missing")),
		"create_again":                 NewResourceInUseException(msg("create_again")),
		"ccf_plain":                    NewConditionalCheckFailedException("", nil),
		"ccf_allold":                   NewConditionalCheckFailedException("", item("ccf_allold")),
		"tx_cancel":                    NewTransactionCanceledException(reasons("tx_cancel")),
		"tx_cancel_noold":              NewTransactionCanceledException(reasons("tx_cancel_noold")),
		"tx_idem_2":                    NewIdempotentParameterMismatchException(" "), // Local: empty message
	}
	for name, e := range build {
		t.Run(name, func(t *testing.T) {
			c := golden.Cases[name]
			if e.Status != c.Status {
				t.Errorf("status = %d, want %d", e.Status, c.Status)
			}
			want := map[string]any{}
			for k, v := range c.Body {
				want[k] = v
			}
			localType := want["__type"].(string)
			if got, w := e.Name(), localType[strings.LastIndexByte(localType, '#')+1:]; got != w {
				t.Fatalf("name = %s, want %s", got, w)
			}
			want["__type"] = e.Type
			if m, ok := want["Message"]; ok {
				delete(want, "Message")
				want[e.MessageKey()] = m
			}
			if name == "tx_idem_2" {
				want["Message"] = " "
			}
			b, err := json.Marshal(e)
			if err != nil {
				t.Fatal(err)
			}
			var got map[string]any
			_ = json.Unmarshal(b, &got)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got  %s\nwant %v", b, want)
			}
		})
	}
	if len(build) != len(golden.Cases)-2 { // list_tables_ok and unknown_op are not errors we build from Local
		t.Errorf("golden cases not all covered: %d vs %d", len(build), len(golden.Cases))
	}
}

// TestRealSyntaxGolden replays the bodies probed on the real endpoint
// through CheckSyntax: pass means the real endpoint went on to
// authentication, fail means SerializationException.
func TestRealSyntaxGolden(t *testing.T) {
	raw, err := os.ReadFile("testdata/real_syntax.json")
	if err != nil {
		t.Fatal(err)
	}
	var golden struct {
		Cases []struct {
			Body []byte `json:"body_b64"`
			Pass bool   `json:"pass"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatal(err)
	}
	if len(golden.Cases) < 150 {
		t.Fatalf("%d cases", len(golden.Cases))
	}
	for _, c := range golden.Cases {
		err := CheckSyntax(c.Body)
		if (err == nil) != c.Pass {
			t.Errorf("CheckSyntax(%q) = %v, real endpoint pass = %v", c.Body, err, c.Pass)
		}
		if err != nil && !IsError(err, "SerializationException") {
			t.Errorf("CheckSyntax(%q) = %v", c.Body, err)
		}
	}
	// No depth limit, and no recursion: 16 MiB of '[' must not blow the stack.
	deep := bytes.Repeat([]byte("["), DefaultMaxBodyBytes)
	if CheckSyntax(deep) == nil {
		t.Error("unterminated deep array accepted")
	}
	deep = append(bytes.Repeat([]byte("["), 1<<20), bytes.Repeat([]byte("]"), 1<<20)...)
	if err := CheckSyntax(deep); err != nil {
		t.Errorf("deep array: %v", err)
	}
}
