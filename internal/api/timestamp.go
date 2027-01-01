// This file holds Timestamp, the date type of the JSON 1.0 protocol, and Ptr.

package api

import (
	"bytes"
	"errors"
	"math"
	"strconv"
	"time"

	"github.com/qneyrat/dynafdb/internal/types"
)

// Timestamp is a point in time as the DynamoDB JSON 1.0 protocol carries it:
// a JSON number of seconds since the Unix epoch, with millisecond precision
// (for example CreationDateTime 1797849348.257).
//
// MarshalJSON always writes three decimals ("1797849348.257", "0.000"), as
// DynamoDB Local does. UnmarshalJSON accepts any JSON number (integer,
// fraction or exponent form) and rounds it to the millisecond, as the AWS SDKs
// do; the result is in UTC. JSON strings are rejected.
//
// Timestamp inherits IsZero from time.Time, which omitzero uses: a non-nil
// *Timestamp holding the zero time.Time (year 1) is omitted like a nil one.
// The Unix epoch (time.Unix(0, 0)) is not zero and is sent as 0.000.
type Timestamp struct {
	time.Time
}

// NewTimestamp returns a pointer to a Timestamp holding t, for filling
// optional date fields.
func NewTimestamp(t time.Time) *Timestamp { return &Timestamp{Time: t} }

// EpochSeconds returns the timestamp as fractional seconds since the Unix epoch,
// rounded to the millisecond.
func (t Timestamp) EpochSeconds() float64 { return float64(t.UnixMilli()) / 1000 }

// MarshalJSON implements json.Marshaler.
func (t Timestamp) MarshalJSON() ([]byte, error) {
	return appendEpochMillis(nil, t.Round(time.Millisecond).UnixMilli()), nil
}

func appendEpochMillis(dst []byte, ms int64) []byte {
	u := uint64(ms)
	if ms < 0 {
		dst = append(dst, '-')
		u = uint64(-ms)
	}
	dst = strconv.AppendUint(dst, u/1000, 10)
	frac := u % 1000
	return append(dst, '.', byte('0'+frac/100), byte('0'+frac/10%10), byte('0'+frac%10))
}

// timestampError is the service's text for a value that is not a number.
type timestampError string

func (e timestampError) Error() string { return string(e) }

// maxSeconds is about three million years. The service reads any number (10^18
// is a date "greater than the current timestamp"); past this one it only
// matters that it is far away.
const maxSeconds = 1e14

// UnmarshalJSON implements json.Unmarshaler. A JSON null leaves t unchanged.
func (t *Timestamp) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if string(b) == "null" {
		return nil
	}
	if len(b) == 0 || b[0] != '-' && (b[0] < '0' || b[0] > '9') {
		first := byte('"')
		if len(b) > 0 {
			first = b[0]
		}
		return timestampError(types.WrongJSONType(first, "Date"))
	}
	f, err := strconv.ParseFloat(string(b), 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) || math.IsNaN(f) {
		return timestampError(types.WrongJSONType(b[0], "Date"))
	}
	f = max(-maxSeconds, min(maxSeconds, f))
	t.Time = time.UnixMilli(int64(math.Round(f * 1000))).UTC()
	return nil
}

// Ptr returns a pointer to v. Every optional scalar and enumeration field of
// the API structs is a pointer; Ptr fills them in one expression:
//
//	out := &DescribeTimeToLiveOutput{TimeToLiveDescription: &TimeToLiveDescription{
//		TimeToLiveStatus: Ptr(TimeToLiveStatusDisabled),
//	}}
func Ptr[T any](v T) *T { return &v }
