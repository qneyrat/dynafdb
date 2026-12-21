package differential

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

// Target prefixes of the two JSON 1.0 APIs.
const (
	PrefixDynamoDB = "DynamoDB_20120810."
	PrefixStreams  = "DynamoDBStreams_20120810."
)

// Side is one endpoint under test (DynamoDB Local or dynafdb).
type Side struct {
	Name string
	URL  string
	HTTP *http.Client
}

// Resp is one HTTP answer: the status and the decoded JSON body.
type Resp struct {
	Status int
	Body   map[string]any
	// Err is a transport error (no answer at all).
	Err error
}

// ErrType is the short __type of an error answer ("ValidationException"),
// empty for a success.
func (r Resp) ErrType() string {
	if r.Status == 200 {
		return ""
	}
	t, _ := r.Body["__type"].(string)
	if i := strings.LastIndexByte(t, '#'); i >= 0 {
		t = t[i+1:]
	}
	return t
}

// ErrMessage is the message of an error answer ("message" or "Message").
func (r Resp) ErrMessage() string {
	for k, v := range r.Body {
		if strings.EqualFold(k, "message") {
			s, _ := v.(string)
			return s
		}
	}
	return ""
}

var signer = v4.NewSigner()

// Do sends one request. target is the full X-Amz-Target
// ("DynamoDB_20120810.PutItem"); body is the JSON payload. The request is
// signed with dummy credentials (DynamoDB Local checks the header's shape).
func (s *Side) Do(ctx context.Context, target string, body []byte) Resp {
	var last Resp
	for attempt := 0; attempt < 3; attempt++ {
		last = s.do(ctx, target, body)
		if last.Err == nil {
			return last
		}
		time.Sleep(50 * time.Millisecond)
	}
	return last
}

func (s *Side) do(ctx context.Context, target string, body []byte) Resp {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL+"/", bytes.NewReader(body))
	if err != nil {
		return Resp{Err: err}
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", target)
	sum := sha256.Sum256(body)
	creds := aws.Credentials{AccessKeyID: "x", SecretAccessKey: "x"}
	if err := signer.SignHTTP(ctx, creds, req, hex.EncodeToString(sum[:]), "dynamodb", "us-east-1", time.Now()); err != nil {
		return Resp{Err: err}
	}
	c := s.HTTP
	if c == nil {
		c = http.DefaultClient
	}
	res, err := c.Do(req)
	if err != nil {
		return Resp{Err: err}
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		return Resp{Err: err}
	}
	out := Resp{Status: res.StatusCode, Body: map[string]any{}}
	if len(bytes.TrimSpace(raw)) > 0 {
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		if err := d.Decode(&out.Body); err != nil {
			out.Body = map[string]any{"__raw": string(raw)}
		}
	}
	return out
}

// Call is Do for a DynamoDB operation ("PutItem") with a Go value as body.
func (s *Side) Call(ctx context.Context, op string, body any) Resp {
	return s.callTarget(ctx, PrefixDynamoDB+op, body)
}

// CallStreams is Do for a DynamoDB Streams operation ("GetRecords").
func (s *Side) CallStreams(ctx context.Context, op string, body any) Resp {
	return s.callTarget(ctx, PrefixStreams+op, body)
}

func (s *Side) callTarget(ctx context.Context, target string, body any) Resp {
	b, err := json.Marshal(body)
	if err != nil {
		return Resp{Err: fmt.Errorf("marshal: %w", err)}
	}
	return s.Do(ctx, target, b)
}
