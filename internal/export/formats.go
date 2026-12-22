package export

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/klauspost/compress/zstd"

	"github.com/qneyrat/dynafdb/internal/number"
	"github.com/qneyrat/dynafdb/internal/types"
)

// ---- Writing data files (exports).

// appendItemLine appends a full-export line: {"Item":{...}} (DYNAMODB_JSON)
// or $ion_1_0 {Item:{...}} (ION), with a newline.
func appendItemLine(dst []byte, format string, item types.Item) ([]byte, error) {
	if format == formatION {
		dst = append(dst, "$ion_1_0 {Item:"...)
		dst = appendIonStruct(dst, item)
		return append(dst, "}\n"...), nil
	}
	dst = append(dst, `{"Item":`...)
	b, err := item.MarshalJSON()
	if err != nil {
		return nil, err
	}
	dst = append(dst, b...)
	return append(dst, "}\n"...), nil
}

// appendChangeLine appends an incremental-export line: Metadata
// (WriteTimestampMicros), Keys, then OldImage and NewImage when present,
// as the service documents them (developerguide S3DataExport.Output.html).
func appendChangeLine(dst []byte, format string, keyItem, old, new types.Item, micros int64) ([]byte, error) {
	ts := strconv.FormatInt(micros, 10)
	if format == formatION {
		dst = append(dst, "$ion_1_0 {Record:{Keys:"...)
		dst = appendIonStruct(dst, keyItem)
		dst = append(dst, ",Metadata:{WriteTimestampMicros:"...)
		dst = append(dst, ionDecimal(ts)...)
		dst = append(dst, '}')
		if old != nil {
			dst = append(dst, ",OldImage:"...)
			dst = appendIonStruct(dst, old)
		}
		if new != nil {
			dst = append(dst, ",NewImage:"...)
			dst = appendIonStruct(dst, new)
		}
		return append(dst, "}}\n"...), nil
	}
	dst = append(dst, `{"Metadata":{"WriteTimestampMicros":{"N":"`...)
	dst = append(dst, ts...)
	dst = append(dst, `"}},"Keys":`...)
	for _, part := range []struct {
		name string
		it   types.Item
	}{{"", keyItem}, {"OldImage", old}, {"NewImage", new}} {
		if part.it == nil {
			continue
		}
		if part.name != "" {
			dst = append(dst, `,"`+part.name+`":`...)
		}
		b, err := part.it.MarshalJSON()
		if err != nil {
			return nil, err
		}
		dst = append(dst, b...)
	}
	return append(dst, "}\n"...), nil
}

// gzipBytes compresses b (deterministic: same bytes, same output).
func gzipBytes(b []byte) ([]byte, error) {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(b); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// ---- Amazon Ion text (the subset DynamoDB writes and reads).
//
// Mapping (developerguide S3DataExport.Output.html, S3DataImport.Format.html):
// S string, N decimal, B blob, BOOL bool, NULL null, SS/NS/BS lists
// annotated $dynamodb_SS/$dynamodb_NS/$dynamodb_BS, L list, M struct.
// Decimals are written as the documented examples: 103 is "103.", 600 is
// "6d2", 1.5 is "1.5".

func appendIonStruct(dst []byte, m types.Item) []byte {
	dst = append(dst, '{')
	for i, k := range sortedNames(m) {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendIonSymbol(dst, k)
		dst = append(dst, ':')
		dst = appendIon(dst, m[k])
	}
	return append(dst, '}')
}

func sortedNames(m types.Item) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func appendIon(dst []byte, a types.AV) []byte {
	switch a.Kind {
	case types.KindS:
		return appendIonString(dst, a.S)
	case types.KindN:
		return append(dst, ionDecimal(a.N)...)
	case types.KindB:
		return appendIonBlob(dst, a.B)
	case types.KindBOOL:
		return strconv.AppendBool(dst, a.BOOL)
	case types.KindNULL:
		return append(dst, "null"...)
	case types.KindSS:
		dst = append(dst, "$dynamodb_SS::["...)
		for i, s := range a.SS {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendIonString(dst, s)
		}
		return append(dst, ']')
	case types.KindNS:
		dst = append(dst, "$dynamodb_NS::["...)
		for i, n := range a.NS {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = append(dst, ionDecimal(n)...)
		}
		return append(dst, ']')
	case types.KindBS:
		dst = append(dst, "$dynamodb_BS::["...)
		for i, b := range a.BS {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendIonBlob(dst, b)
		}
		return append(dst, ']')
	case types.KindL:
		dst = append(dst, '[')
		for i, v := range a.L {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendIon(dst, v)
		}
		return append(dst, ']')
	case types.KindM:
		return appendIonStruct(dst, a.M)
	}
	return append(dst, "null"...)
}

// ionDecimal writes a canonical DynamoDB number as an Ion decimal.
func ionDecimal(n string) string {
	if strings.ContainsAny(n, ".eE") {
		return n
	}
	neg := strings.HasPrefix(n, "-")
	digits := strings.TrimPrefix(n, "-")
	trimmed := strings.TrimRight(digits, "0")
	sign := ""
	if neg {
		sign = "-"
	}
	if trimmed == "" || len(trimmed) == len(digits) {
		return n + "."
	}
	return sign + trimmed + "d" + strconv.Itoa(len(digits)-len(trimmed))
}

func appendIonBlob(dst, b []byte) []byte {
	dst = append(dst, "{{"...)
	dst = base64.StdEncoding.AppendEncode(dst, b)
	return append(dst, "}}"...)
}

func appendIonString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	dst = appendIonEscaped(dst, s, '"')
	return append(dst, '"')
}

func appendIonEscaped(dst []byte, s string, quote byte) []byte {
	for _, r := range s {
		switch {
		case r == rune(quote) || r == '\\':
			dst = append(dst, '\\', byte(r))
		case r == '\n':
			dst = append(dst, `\n`...)
		case r == '\t':
			dst = append(dst, `\t`...)
		case r == '\r':
			dst = append(dst, `\r`...)
		case r < 0x20 || r == 0x7f:
			dst = append(dst, fmt.Sprintf(`\x%02x`, r)...)
		default:
			dst = append(dst, string(r)...)
		}
	}
	return dst
}

func appendIonSymbol(dst []byte, s string) []byte {
	if ionIdentifier(s) {
		return append(dst, s...)
	}
	dst = append(dst, '\'')
	dst = appendIonEscaped(dst, s, '\'')
	return append(dst, '\'')
}

func ionIdentifier(s string) bool {
	if s == "" || s == "null" || s == "true" || s == "false" || s == "nan" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || i > 0 && c >= '0' && c <= '9'
		if !ok {
			return false // '$' too: $ion_1_0 and $<n> are system symbols
		}
	}
	return true
}

// ---- Reading data files (imports).

// rowError is a row the import refuses. fatal ends the reading of the file
// (the rows after it are neither imported nor counted); otherwise the next
// row is read (measured by ExtendDB on DynamoDB, 2026-11-03 to 2026-11-22:
// a line that is not JSON, has no Item member, a B value that is not padded
// base64 or a value that is not a number ends the file; a missing key, a
// key of another type or a number out of range is skipped).
type rowError struct {
	msg   string
	fatal bool
}

func (e *rowError) Error() string { return e.msg }

// rowReader reads the items of one source file.
type rowReader interface {
	// Next returns the next item, io.EOF at the end, a *rowError for a
	// refused row, or another error (the source could not be read).
	Next() (types.Item, error)
}

// decompress wraps r as the InputCompressionType says.
func decompress(r io.Reader, compression string) (io.Reader, func(), error) {
	switch compression {
	case compressionGZIP:
		z, err := gzip.NewReader(r)
		if err != nil {
			return nil, nil, err
		}
		return z, func() { _ = z.Close() }, nil
	case compressionZSTD:
		z, err := zstd.NewReader(r)
		if err != nil {
			return nil, nil, err
		}
		return z, z.Close, nil
	}
	return r, func() {}, nil
}

// classify turns a decoding error of an item into a row error.
func classify(err error) error {
	var te *types.Error
	if errors.As(err, &te) {
		fatal := te.Reason == types.ReasonSyntax || te.Reason == types.ReasonNumber && strings.Contains(te.Message, number.MsgNotANumber)
		return &rowError{msg: te.Message, fatal: fatal}
	}
	return &rowError{msg: err.Error(), fatal: true}
}

// jsonReader reads DYNAMODB_JSON: one {"Item": {...}} object per line;
// empty lines are skipped.
type jsonReader struct{ r *bufio.Reader }

func newJSONReader(r io.Reader) *jsonReader { return &jsonReader{r: bufio.NewReaderSize(r, 1<<20)} }

func (j *jsonReader) Next() (types.Item, error) {
	for {
		line, err := j.r.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) == 0 {
			if err != nil {
				if err == io.EOF {
					return nil, io.EOF
				}
				return nil, err
			}
			continue
		}
		if err != nil && err != io.EOF {
			return nil, err
		}
		var outer map[string]json.RawMessage
		if e := json.Unmarshal(line, &outer); e != nil {
			return nil, &rowError{msg: "Invalid JSON: " + e.Error(), fatal: true}
		}
		raw, ok := outer["Item"]
		if !ok {
			return nil, &rowError{msg: "Missing Item", fatal: true}
		}
		it, e := types.ParseItem(raw)
		if e != nil {
			re := classify(e).(*rowError)
			var te *types.Error
			if !re.fatal && errors.As(e, &te) && te.Reason == types.ReasonNumber && hasNaN(raw) {
				// The first number refused was out of range, but the row
				// holds one that is not a number: that ends the file
				// (measured by ExtendDB, after-a-number-out-of-range).
				re.fatal = true
			}
			return nil, re
		}
		if it == nil {
			return nil, &rowError{msg: "Missing Item", fatal: true}
		}
		return it, nil
	}
}

// importNumberOK reports whether ImportTable reads s as a number: it
// reads the exponent as a 32-bit integer, so 1E2147483648 is not a number
// there (measured by ExtendDB on DynamoDB, 2026-11-11), while the item
// operations read it as an overflow.
func importNumberOK(s string) bool {
	if _, err := number.Parse(s); err != nil && err.Error() == number.MsgNotANumber {
		return false
	}
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		if _, err := strconv.ParseInt(s[i+1:], 10, 32); err != nil {
			return false
		}
	}
	return true
}

// hasNaN reports whether the attribute values in raw JSON hold an N or an
// NS element ImportTable does not read as a number.
func hasNaN(raw []byte) bool {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return false
	}
	var walk func(v any) bool
	walk = func(v any) bool {
		switch x := v.(type) {
		case map[string]any:
			for k, e := range x {
				switch k {
				case "N":
					if s, ok := e.(string); ok && !importNumberOK(s) {
						return true
					}
				case "NS":
					if l, ok := e.([]any); ok {
						for _, m := range l {
							if s, ok := m.(string); ok && !importNumberOK(s) {
								return true
							}
						}
					}
				}
				if walk(e) {
					return true
				}
			}
		case []any:
			for _, e := range x {
				if walk(e) {
					return true
				}
			}
		}
		return false
	}
	return walk(v)
}

// csvReader reads CSV: the first line is the header unless HeaderList is
// given; key attributes of the table and of its indexes take their declared
// type, every other column is a string, and empty columns are left out
// (developerguide S3DataImport.Format.html).
type csvReader struct {
	r      *csv.Reader
	header []string
	kinds  map[string]types.Kind
}

func newCSVReader(r io.Reader, delim rune, header []string, kinds map[string]types.Kind) *csvReader {
	c := csv.NewReader(r)
	c.Comma = delim
	c.FieldsPerRecord = -1
	c.ReuseRecord = false
	return &csvReader{r: c, header: header, kinds: kinds}
}

func (c *csvReader) Next() (types.Item, error) {
	for {
		rec, err := c.r.Read()
		if err == io.EOF {
			return nil, io.EOF
		}
		if err != nil {
			var pe *csv.ParseError
			if errors.As(err, &pe) {
				return nil, &rowError{msg: err.Error(), fatal: true}
			}
			return nil, err
		}
		if c.header == nil {
			c.header = rec
			continue
		}
		if len(rec) == 1 && rec[0] == "" {
			continue
		}
		if len(rec) != len(c.header) {
			return nil, &rowError{msg: fmt.Sprintf("The number of columns (%d) does not match the header (%d)", len(rec), len(c.header))}
		}
		it := types.Item{}
		for i, v := range rec {
			if v == "" {
				continue
			}
			name := c.header[i]
			switch c.kinds[name] {
			case types.KindN:
				d, err := number.Parse(v)
				if err != nil {
					return nil, &rowError{msg: err.Error()}
				}
				it[name] = types.N(d.Canonical())
			case types.KindB:
				b, err := base64.StdEncoding.DecodeString(v)
				if err != nil {
					return nil, &rowError{msg: "Invalid base64 value for " + name}
				}
				it[name] = types.B(b)
			default:
				it[name] = types.S(v)
			}
		}
		return it, nil
	}
}
