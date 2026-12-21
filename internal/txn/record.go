package txn

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// outcome is what a TransactWriteItems stores in its marker or token record
// (after fdbx.MarkerValue's 8-byte commit time), as JSON.
type outcome struct {
	// ID identifies the transaction loop that wrote the record.
	ID string `json:"id,omitempty"`
	// Hash identifies the request content (ClientRequestToken).
	Hash []byte `json:"h,omitempty"`
	// T is the request time (Unix ms, Executor.Now) for the token expiry.
	T int64 `json:"t"`
	// Consumed holds the capacity per table, in first-charged order and
	// already doubled, with the index details: the reply renders it in the
	// mode of the request.
	Consumed []capacity.Consumed `json:"c,omitempty"`
	// Err is a failure committed after an uncertain attempt (see runWrite);
	// a token record holding one is treated as absent by later requests.
	Err *storedError `json:"e,omitempty"`
}

func (o *outcome) time() time.Time { return time.UnixMilli(o.T) }

func (o *outcome) fail(pe *protocol.Error) *outcome {
	o.Err = newStoredError(pe)
	o.Consumed = nil
	return o
}

func encodeOutcome(o *outcome) ([]byte, error) { return json.Marshal(o) }

func decodeOutcome(b []byte) (*outcome, error) {
	o := &outcome{}
	if err := json.Unmarshal(b, o); err != nil {
		return nil, err
	}
	return o, nil
}

// storedError is a *protocol.Error as JSON (Extra members kept raw).
type storedError struct {
	Type    string                     `json:"type"`
	Message string                     `json:"message,omitempty"`
	Status  int                        `json:"status"`
	Extra   map[string]json.RawMessage `json:"extra,omitempty"`
}

func newStoredError(pe *protocol.Error) *storedError {
	s := &storedError{Type: pe.Type, Message: pe.Message, Status: pe.Status}
	for k, v := range pe.Extra {
		b, err := json.Marshal(v)
		if err != nil {
			continue
		}
		if s.Extra == nil {
			s.Extra = map[string]json.RawMessage{}
		}
		s.Extra[k] = b
	}
	return s
}

func (s *storedError) protocolError() *protocol.Error {
	pe := &protocol.Error{Type: s.Type, Message: s.Message, Status: s.Status}
	for k, v := range s.Extra {
		if pe.Extra == nil {
			pe.Extra = map[string]any{}
		}
		pe.Extra[k] = v
	}
	return pe
}

// RequestHash identifies the content of a TransactWriteItems request for
// ClientRequestToken: SHA-256 of its TransactItems member, re-encoded with
// sorted object keys and numbers kept as written. Observed on DynamoDB
// Local: the order of members and attributes does not matter, the order of
// the actions, the expressions' text and the numbers' text do ("1" and
// "1.0" differ); ClientRequestToken, ReturnConsumedCapacity and
// ReturnItemCollectionMetrics are not part of it.
func RequestHash(body []byte) ([]byte, error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(body, &top); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(top["TransactItems"]))
	dec.UseNumber()
	var v any
	if len(top["TransactItems"]) > 0 {
		if err := dec.Decode(&v); err != nil {
			return nil, err
		}
	}
	canon, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	h := sha256.Sum256(canon)
	return h[:], nil
}

// HashInput is RequestHash for a decoded request (numbers canonical).
func HashInput(in *api.TransactWriteItemsInput) ([]byte, error) {
	b, err := json.Marshal(struct {
		TransactItems []api.TransactWriteItem
	}{in.TransactItems})
	if err != nil {
		return nil, err
	}
	return RequestHash(b)
}

// Token and marker garbage collection.
const (
	// KindTokenGC is the periodic job clearing expired tokens and markers.
	KindTokenGC = "txn.token-gc"
	// TokenGCEvery is its period.
	TokenGCEvery = 5 * time.Minute
	tokenGCBatch = 1000
)

type gcState struct {
	Tag   int    `json:"tag"`             // 0: tokens, 1: markers
	After []byte `json:"after,omitempty"` // last key looked at
}

// GCHandler sweeps the tokens and markers of the txn directory, a batch per
// step, clearing those committed more than TokenTTL ago (wall clock of the
// commit, fdbx.MarkerTime).
func (x *Executor) GCHandler() jobs.Handler {
	tags := []byte{keys.TagToken, keys.TagMarker}
	return jobs.Handler{Step: func(_ context.Context, tr fdb.Transaction, t *jobs.Task) (jobs.Step, error) {
		var st gcState
		if len(t.State) > 0 {
			if err := json.Unmarshal(t.State, &st); err != nil {
				return jobs.Step{}, err
			}
		}
		if st.Tag >= len(tags) {
			return jobs.Step{Done: true}, nil
		}
		b, e := keys.SpaceRange(x.space, tags[st.Tag])
		if st.After != nil {
			b = append(append([]byte(nil), st.After...), 0x00)
		}
		kvs, err := tr.Snapshot().GetRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}, fdb.RangeOptions{Limit: tokenGCBatch}).GetSliceWithError()
		if err != nil {
			return jobs.Step{}, err
		}
		cutoff := time.Now().Add(-TokenTTL)
		for _, kv := range kvs {
			if !isRecordKey(x.space, tags[st.Tag], kv.Key) {
				continue // a later piece of a chunked record
			}
			if ts, ok := fdbx.MarkerTime(kv.Value); !ok || ts.Before(cutoff) {
				mb, me := fdbx.MarkerRange(kv.Key)
				// Conflict with a request rewriting the record meanwhile.
				if err := tr.AddReadConflictKey(kv.Key); err != nil {
					return jobs.Step{}, err
				}
				tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(mb), End: fdb.Key(me)})
			}
		}
		next := gcState{Tag: st.Tag}
		if len(kvs) < tokenGCBatch {
			next = gcState{Tag: st.Tag + 1}
		} else {
			next.After = kvs[len(kvs)-1].Key
		}
		if next.Tag >= len(tags) {
			return jobs.Step{Done: true}, nil
		}
		raw, _ := json.Marshal(next)
		return jobs.Step{State: raw}, nil
	}}
}

func isRecordKey(space []byte, tag byte, k []byte) bool {
	if tag == keys.TagToken {
		_, err := keys.DecodeTokenKey(space, k)
		return err == nil
	}
	_, err := keys.DecodeMarkerKey(space, k)
	return err == nil
}
