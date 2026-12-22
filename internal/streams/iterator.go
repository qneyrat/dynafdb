package streams

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"strings"

	"github.com/qneyrat/dynafdb/internal/keys"
)

// MaxIteratorLen is the longest ShardIterator DynamoDB accepts.
const MaxIteratorLen = 2048

const iteratorVersion byte = 1

// position is what a shard iterator designates: the records of one shard
// at or after a versionstamp.
type position struct {
	TableID  string
	Gen      uint64
	Shard    int
	After    bool // records > VS (else >= VS)
	VS       keys.Versionstamp
	IssuedMs int64
}

// encodeIterator returns "<streamArn>|1|<base64>", the shape DynamoDB
// uses; the base64 part is the position followed by a truncated
// HMAC-SHA256 over the ARN and the position, with the cell's key.
func encodeIterator(key []byte, arn string, p position) string {
	b := []byte{iteratorVersion}
	b = binary.AppendUvarint(b, uint64(len(p.TableID)))
	b = append(b, p.TableID...)
	b = binary.AppendUvarint(b, p.Gen)
	b = binary.AppendUvarint(b, uint64(p.Shard))
	if p.After {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	b = append(b, p.VS[:]...)
	b = binary.BigEndian.AppendUint64(b, uint64(p.IssuedMs))
	b = append(b, iteratorMAC(key, arn, b)...)
	return arn + "|1|" + base64.StdEncoding.EncodeToString(b)
}

func iteratorMAC(key []byte, arn string, payload []byte) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(arn))
	m.Write([]byte{0})
	m.Write(payload)
	return m.Sum(nil)[:16]
}

// decodeIterator checks and decodes an iterator; ok is false for anything
// this cell did not issue.
func decodeIterator(key []byte, it string) (arn string, p position, ok bool) {
	// "<arn>|<version>|<base64>", where DynamoDB also accepts trailing '|'
	// (an iterator padded with '|' up to 2048 characters still reads) and
	// the version written with leading zeros or '+' ("001", "+1"):
	// measured by the ExtendDB suite, tests/test_streams_sequence_number_form.py;
	// DynamoDB Local reads both.
	parts := strings.Split(it, "|")
	if len(parts) < 3 || !isVersionOne(parts[1]) {
		return "", p, false
	}
	for _, extra := range parts[3:] {
		if extra != "" {
			return "", p, false
		}
	}
	raw, err := base64.StdEncoding.DecodeString(parts[2])
	if err != nil || len(raw) < 1+16 {
		return "", p, false
	}
	payload, mac := raw[:len(raw)-16], raw[len(raw)-16:]
	if !hmac.Equal(mac, iteratorMAC(key, parts[0], payload)) {
		return "", p, false
	}
	b := payload
	if b[0] != iteratorVersion {
		return "", p, false
	}
	b = b[1:]
	n, k := binary.Uvarint(b)
	if k <= 0 || uint64(len(b)-k) < n {
		return "", p, false
	}
	p.TableID = string(b[k : k+int(n)])
	b = b[k+int(n):]
	if p.Gen, k = binary.Uvarint(b); k <= 0 {
		return "", p, false
	}
	b = b[k:]
	sh, k := binary.Uvarint(b)
	if k <= 0 || sh > 0xFFFF {
		return "", p, false
	}
	p.Shard = int(sh)
	b = b[k:]
	if len(b) != 1+keys.VersionstampLen+8 {
		return "", p, false
	}
	p.After = b[0] == 1
	copy(p.VS[:], b[1:])
	p.IssuedMs = int64(binary.BigEndian.Uint64(b[1+keys.VersionstampLen:]))
	return parts[0], p, true
}

// isVersionOne reports whether v is the iterator version 1: decimal digits
// with leading zeros and at most one leading '+'.
func isVersionOne(v string) bool {
	v = strings.TrimPrefix(v, "+")
	v = strings.TrimLeft(v, "0")
	return v == "1"
}
