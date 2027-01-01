package txn

import (
	"bytes"
	"slices"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// Moving a table to another cell (package migrate, P6). ClientRequestToken
// records live in the cell's "txn" directory, not in the tables: the move
// copies, once the source is fenced, the records younger than TokenTTL of
// the transactions that wrote to the table (their outcome names the
// tables), so that a client repeating a TransactWriteItems with the same
// token after the move gets the first answer and nothing is applied
// twice. Markers of requests without token only serve the retries of one
// request in its own cell: they are not copied.

// TokenRecord is a token record read for a move: its key relative to the
// cell's txn space, and its pieces (marker chunks) in order.
type TokenRecord struct {
	Token  string
	Pieces [][]byte
}

// TokensRange is the key range of every token record of the cell.
func (x *Executor) TokensRange() (begin, end []byte) {
	return keys.SpaceRange(x.space, keys.TagToken)
}

// TokensOf reads up to about limit token records from key begin
// (TokensRange, or a previous next) to the end of the token space, and
// returns those younger than TokenTTL whose transaction wrote to table,
// then where to resume (nil at the end).
func (x *Executor) TokensOf(tr fdb.ReadTransaction, table string, begin []byte, limit int) (out []TokenRecord, next []byte, err error) {
	_, end := x.TokensRange()
	kvs, err := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(begin), End: fdb.Key(end)}, fdb.RangeOptions{Limit: limit, Mode: fdb.StreamingModeWantAll}).GetSliceWithError()
	if err != nil {
		return nil, nil, err
	}
	type group struct {
		key []byte
		rec TokenRecord
	}
	var groups []group
	for _, kv := range kvs {
		if n := len(groups); n > 0 {
			// Not a mere prefix: the key of token "a\x00b" starts with the
			// whole key of token "a".
			if _, e := keys.ComponentRange(groups[n-1].key); bytes.Compare(kv.Key, e) < 0 {
				groups[n-1].rec.Pieces = append(groups[n-1].rec.Pieces, kv.Value)
				continue
			}
		}
		tok, err := keys.DecodeTokenKey(x.space, kv.Key)
		if err != nil {
			return nil, nil, err
		}
		groups = append(groups, group{key: append([]byte(nil), kv.Key...), rec: TokenRecord{Token: tok, Pieces: [][]byte{kv.Value}}})
	}
	if len(kvs) == limit && len(groups) > 0 {
		lastG := groups[len(groups)-1]
		if len(groups) > 1 {
			// The page may have cut the last record: resume at its first piece.
			groups, next = groups[:len(groups)-1], lastG.key
		} else {
			// One record fills the page: read it whole.
			b, e := keys.ComponentRange(lastG.key)
			rest, err := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}, fdb.RangeOptions{Mode: fdb.StreamingModeWantAll}).GetSliceWithError()
			if err != nil {
				return nil, nil, err
			}
			groups[0].rec.Pieces = groups[0].rec.Pieces[:0]
			for _, kv := range rest {
				groups[0].rec.Pieces = append(groups[0].rec.Pieces, kv.Value)
			}
			next = e
		}
	}
	now := x.now()
	for _, g := range groups {
		v := bytes.Join(g.rec.Pieces, nil)
		rec, err := decodeOutcome(fdbx.MarkerPayload(v))
		if err != nil || rec.Err != nil || now.Sub(rec.time()) >= TokenTTL {
			continue
		}
		for _, c := range rec.Consumed {
			if c.TableName == table {
				out = append(out, g.rec)
				break
			}
		}
	}
	return out, next, nil
}

// PutTokensTx writes token records read by TokensOf in another cell,
// except where this cell holds a live record of the same token (another
// request used it here: that one wins, as it would in one cell).
func (x *Executor) PutTokensTx(tr fdb.Transaction, recs []TokenRecord) error {
	now := x.now()
	for _, r := range recs {
		key := x.TokenKey(r.Token)
		v, err := fdbx.ReadMarker(tr, key)
		if err != nil {
			return err
		}
		if v != nil {
			if rec, err := decodeOutcome(fdbx.MarkerPayload(v)); err == nil && rec.Err == nil && now.Sub(rec.time()) < TokenTTL {
				if !slices.Equal(v, bytes.Join(r.Pieces, nil)) {
					continue
				}
			}
		}
		b, e := keys.ComponentRange(key)
		tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)})
		for i, p := range r.Pieces {
			k := key
			if i > 0 {
				k = keys.AppendUint(append([]byte(nil), key...), uint64(i))
			}
			tr.Set(fdb.Key(k), p)
		}
	}
	return nil
}
