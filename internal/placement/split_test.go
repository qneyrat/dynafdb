package placement

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// splitShares runs a BatchWriteItem or BatchGetItem split over cells a
// (table ta, answering okBody) and b (table tb, whose run answers bErr),
// both valid: what the request answers, and how many times a ran.
func splitShares(t *testing.T, op, body, okBody string, bErr error) (any, error, int) {
	t.Helper()
	runs := 0
	a := fakeCell("a", map[string]protocol.Handler{op: func(ctx context.Context, _ *protocol.Request) (any, error) {
		if !engine.ValidateOnly(ctx) {
			runs++
		}
		return []byte(okBody), nil
	}})
	b := fakeCell("b", map[string]protocol.Handler{op: func(ctx context.Context, _ *protocol.Request) (any, error) {
		if engine.ValidateOnly(ctx) {
			return []byte(`{}`), nil
		}
		return nil, bErr
	}})
	r := fakeRouter(a, b)
	req := fakeRequest(op, body)
	var top, items map[string]json.RawMessage
	if err := json.Unmarshal(req.Body, &top); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(top["RequestItems"], &items); err != nil {
		t.Fatal(err)
	}
	out, err := r.splitBatch(context.Background(), req, top, items, []*part{{c: a, keys: []string{"ta"}}, {c: b, keys: []string{"tb"}}})
	return out, err, runs
}

const splitWriteBody = `{"RequestItems":{"ta":[{"PutRequest":{"Item":{"pk":{"S":"1"}}}}],"tb":[{"PutRequest":{"Item":{"pk":{"S":"2"}}}}]}}`

// TestSplitBatchWriteMaybeAppliedNotUnprocessed: a BatchWriteItem share
// that fails while another share ran may have committed some of its
// groups: the engine answers 503 for a group of unknown outcome (review
// C6), a 500 proves nothing either, and a client error of a later group
// comes after the groups that committed before it. The request fails with
// that error, never 200 with the share in UnprocessedItems, which the
// client resends over the writes made since.
func TestSplitBatchWriteMaybeAppliedNotUnprocessed(t *testing.T) {
	for name, bErr := range map[string]error{
		"503":        protocol.NewServiceUnavailable(""),
		"500":        protocol.NewInternalServerError(""),
		"internal":   errors.New("engine: batch write of unknown outcome"),
		"validation": protocol.NewValidationException("Item size to update has exceeded the maximum allowed size"),
	} {
		out, err, runs := splitShares(t, "BatchWriteItem", splitWriteBody, `{"UnprocessedItems":{}}`, bErr)
		if err == nil {
			t.Errorf("%s: answered %s, want the share's error", name, asBytes(out))
		} else if !errors.Is(err, bErr) {
			t.Errorf("%s: answered %v, want the share's error %v", name, err, bErr)
		}
		if runs != 1 {
			t.Errorf("%s: share a ran %d times", name, runs)
		}
	}
}

// TestSplitBatchRefusedShareUnprocessed: a share refused before running
// anything (throttling, its table gone) is still answered in
// Unprocessed*, and so is a BatchGetItem share failing with 503 (a read:
// resending it loses nothing).
func TestSplitBatchRefusedShareUnprocessed(t *testing.T) {
	for name, bErr := range map[string]error{
		"throttled":   protocol.NewThrottlingException(""),
		"provisioned": protocol.NewProvisionedThroughputExceededException(""),
		"gone":        protocol.NewResourceNotFoundException(""),
	} {
		out, err, _ := splitShares(t, "BatchWriteItem", splitWriteBody, `{"UnprocessedItems":{}}`, bErr)
		if err != nil || !strings.Contains(string(asBytes(out)), `"UnprocessedItems":{"tb"`) {
			t.Errorf("%s: %s, %v; want tb in UnprocessedItems", name, asBytes(out), err)
		}
	}
	body := `{"RequestItems":{"ta":{"Keys":[{"pk":{"S":"1"}}]},"tb":{"Keys":[{"pk":{"S":"2"}}]}}}`
	out, err, _ := splitShares(t, "BatchGetItem", body, `{"Responses":{"ta":[]}}`, protocol.NewServiceUnavailable(""))
	if err != nil || !strings.Contains(string(asBytes(out)), `"UnprocessedKeys":{"tb"`) {
		t.Fatalf("BatchGetItem: %s, %v; want tb in UnprocessedKeys", asBytes(out), err)
	}
}
