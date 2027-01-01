package streams

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Event names.
const (
	EventInsert = "INSERT"
	EventModify = "MODIFY"
	EventRemove = "REMOVE"
)

// View types.
const (
	ViewKeysOnly = "KEYS_ONLY"
	ViewNew      = "NEW_IMAGE"
	ViewOld      = "OLD_IMAGE"
	ViewBoth     = "NEW_AND_OLD_IMAGES"
)

// recordFormat is the first byte of a stored record.
const recordFormat byte = 1

const (
	flagService byte = 1 << iota
	flagNew
	flagOld
)

var eventCodes = map[string]byte{EventInsert: 1, EventModify: 2, EventRemove: 3}
var eventNames = [...]string{1: EventInsert, 2: EventModify, 3: EventRemove}

// Record is a stream record as stored (one value cut into chunks).
type Record struct {
	Event     string
	Service   bool // written by the service (TTL): userIdentity
	CreatedMs int64
	SizeBytes int64
	Keys      types.Item
	New, Old  types.Item // per the view type
}

// newRecord builds the record of a change from old to new (either may be
// nil, not both) for a stream of view type view. SizeBytes is the size of
// Keys plus the size of each image the record carries (observed on
// DynamoDB Local for the four view types).
func newRecord(view string, key, old, new types.Item, service bool, now time.Time) *Record {
	r := &Record{Service: service, CreatedMs: now.UnixMilli(), Keys: key}
	switch {
	case old == nil:
		r.Event = EventInsert
	case new == nil:
		r.Event = EventRemove
	default:
		r.Event = EventModify
	}
	if view == ViewNew || view == ViewBoth {
		r.New = new
	}
	if view == ViewOld || view == ViewBoth {
		r.Old = old
	}
	r.SizeBytes = int64(types.ItemSize(key))
	if r.New != nil {
		r.SizeBytes += int64(types.ItemSize(r.New))
	}
	if r.Old != nil {
		r.SizeBytes += int64(types.ItemSize(r.Old))
	}
	return r
}

// encode returns the stored form of r.
func (r *Record) encode() []byte {
	b := []byte{recordFormat, eventCodes[r.Event], 0}
	if r.Service {
		b[2] |= flagService
	}
	if r.New != nil {
		b[2] |= flagNew
	}
	if r.Old != nil {
		b[2] |= flagOld
	}
	b = binary.AppendUvarint(b, uint64(r.CreatedMs))
	b = binary.AppendUvarint(b, uint64(r.SizeBytes))
	for _, it := range []types.Item{r.Keys, r.New, r.Old} {
		if it == nil {
			continue
		}
		enc := types.EncodeItem(it)
		b = binary.AppendUvarint(b, uint64(len(enc)))
		b = append(b, enc...)
	}
	return b
}

var errCorrupt = errors.New("streams: corrupt record")

// recordTime reads the creation time of a stored record from its first
// chunk.
func recordTime(chunk0 []byte) (int64, error) {
	if len(chunk0) < 3 || chunk0[0] != recordFormat {
		return 0, errCorrupt
	}
	ms, n := binary.Uvarint(chunk0[3:])
	if n <= 0 {
		return 0, errCorrupt
	}
	return int64(ms), nil
}

// decodeRecord decodes a whole stored record.
func decodeRecord(b []byte) (*Record, error) {
	if len(b) < 3 || b[0] != recordFormat || b[1] == 0 || int(b[1]) >= len(eventNames) {
		return nil, errCorrupt
	}
	r := &Record{Event: eventNames[b[1]], Service: b[2]&flagService != 0}
	flags := b[2]
	b = b[3:]
	ms, n := binary.Uvarint(b)
	if n <= 0 {
		return nil, errCorrupt
	}
	b = b[n:]
	size, n := binary.Uvarint(b)
	if n <= 0 {
		return nil, errCorrupt
	}
	b = b[n:]
	r.CreatedMs, r.SizeBytes = int64(ms), int64(size)
	item := func() (types.Item, error) {
		l, n := binary.Uvarint(b)
		if n <= 0 || uint64(len(b)-n) < l {
			return nil, errCorrupt
		}
		it, err := types.DecodeItem(b[n : n+int(l)])
		b = b[n+int(l):]
		return it, err
	}
	var err error
	if r.Keys, err = item(); err != nil {
		return nil, err
	}
	if flags&flagNew != 0 {
		if r.New, err = item(); err != nil {
			return nil, err
		}
	}
	if flags&flagOld != 0 {
		if r.Old, err = item(); err != nil {
			return nil, err
		}
	}
	if len(b) != 0 {
		return nil, errCorrupt
	}
	return r, nil
}

// pageRecordBytes is what a record counts for in a GetRecords page beside its
// new item.
const pageRecordBytes = 436

// pageBytes is what r counts for in a GetRecords page (ExtendDB suite,
// tests/test_streams_page_bytes.py): its new item and 436 bytes. The service
// also counts an item the view type leaves out of the record; the stored
// record does not have its size, so only the keys count then, as for a
// REMOVE.
func (r *Record) pageBytes() int {
	if r.New != nil {
		return pageRecordBytes + types.ItemSize(r.New)
	}
	return pageRecordBytes + types.ItemSize(r.Keys)
}

// EventID derives a stable eventID (UUID form, as DynamoDB Local writes
// it) from the table and the sequence number: reading a record twice
// gives the same ID.
func EventID(tableID string, vs keys.Versionstamp) string {
	h := sha256.New()
	h.Write([]byte(tableID))
	h.Write(vs[:])
	var b [16]byte
	copy(b[:], h.Sum(nil))
	b[6] = b[6]&0x0f | 0x50
	b[8] = b[8]&0x3f | 0x80
	var s [36]byte
	hex.Encode(s[0:8], b[0:4])
	s[8] = '-'
	hex.Encode(s[9:13], b[4:6])
	s[13] = '-'
	hex.Encode(s[14:18], b[6:8])
	s[18] = '-'
	hex.Encode(s[19:23], b[8:10])
	s[23] = '-'
	hex.Encode(s[24:], b[10:])
	return string(s[:])
}

// ServicePrincipal is the userIdentity of records written by the service
// (TTL deletions).
const ServicePrincipal = "dynamodb.amazonaws.com"

// render builds the API record. ApproximateCreationDateTime is the second of
// the write (ExtendDB suite, tests/test_streams_at_timestamp.py; DynamoDB
// Local rounds down to the minute).
func (r *Record) render(tableID, region, view string, vs keys.Versionstamp) api.Record {
	created := time.UnixMilli(r.CreatedMs).UTC().Truncate(time.Second)
	out := api.Record{
		EventID:      api.Ptr(EventID(tableID, vs)),
		EventName:    api.Ptr(api.OperationType(r.Event)),
		EventVersion: api.Ptr("1.1"),
		EventSource:  api.Ptr("aws:dynamodb"),
		AwsRegion:    api.Ptr(region),
		Dynamodb: &api.StreamRecord{
			ApproximateCreationDateTime: api.NewTimestamp(created),
			Keys:                        r.Keys,
			NewImage:                    types.TextOrder(r.New),
			OldImage:                    types.TextOrder(r.Old),
			SequenceNumber:              api.Ptr(FormatSeq(vs)),
			SizeBytes:                   api.Ptr(r.SizeBytes),
			StreamViewType:              api.Ptr(api.StreamViewType(view)),
		},
	}
	if r.Service {
		out.UserIdentity = &api.Identity{PrincipalId: api.Ptr(ServicePrincipal), Type: api.Ptr("Service")}
	}
	return out
}
