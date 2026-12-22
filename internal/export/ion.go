package export

import (
	"encoding/base64"
	"fmt"
	"io"
	"math/big"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/qneyrat/dynafdb/internal/number"
	"github.com/qneyrat/dynafdb/internal/types"
)

// ionReader reads an ION import file: Ion text values, each a struct with
// an Item member (or a list of such structs, as in the documented sample),
// after an optional $ion_1_0 version marker. The whole decompressed file
// is read into memory. Supported: structs, lists, s-expressions (as
// lists), strings (short and long), symbols (read as strings), int (also
// hexadecimal and binary), decimal, float (read as a number), blob, clob,
// bool, null and typed nulls, annotations ($dynamodb_SS, _NS, _BS make
// sets; others are ignored), comments. Ion binary and timestamps are
// refused.
type ionReader struct {
	p     ionParser
	stack []ionValue // elements of a top-level list still to return
	err   error
}

type ionKind int

const (
	ionNull ionKind = iota
	ionBool
	ionNumber
	ionString
	ionSymbol
	ionBlob
	ionList
	ionStruct
)

type ionValue struct {
	kind   ionKind
	annots []string
	b      bool
	s      string // number text (canonical), string, symbol
	blob   []byte
	list   []ionValue
	fields []ionField
}

type ionField struct {
	name string
	v    ionValue
}

func newIonReader(r io.Reader) *ionReader {
	data, err := io.ReadAll(r)
	ir := &ionReader{p: ionParser{s: string(data)}, err: err}
	if err == nil && len(data) >= 4 && data[0] == 0xE0 && data[1] == 0x01 {
		ir.err = &rowError{msg: "Ion binary is not supported", fatal: true}
	}
	return ir
}

func (r *ionReader) Next() (types.Item, error) {
	if r.err != nil {
		return nil, r.err
	}
	for {
		var v ionValue
		if len(r.stack) > 0 {
			v, r.stack = r.stack[0], r.stack[1:]
		} else {
			r.p.ws()
			if r.p.eof() {
				return nil, io.EOF
			}
			var err error
			if v, err = r.p.value(0); err != nil {
				r.err = &rowError{msg: err.Error(), fatal: true}
				return nil, r.err
			}
			if v.kind == ionSymbol && strings.HasPrefix(v.s, "$ion_") && len(v.annots) == 0 {
				continue // version marker
			}
			if v.kind == ionList && len(v.annots) == 0 {
				r.stack = v.list
				continue
			}
		}
		if v.kind != ionStruct {
			r.err = &rowError{msg: "Missing Item", fatal: true}
			return nil, r.err
		}
		var item *ionValue
		for i := range v.fields {
			if v.fields[i].name == "Item" {
				item = &v.fields[i].v
			}
		}
		if item == nil || item.kind != ionStruct {
			r.err = &rowError{msg: "Missing Item", fatal: true}
			return nil, r.err
		}
		it, err := ionItem(item)
		if err != nil {
			return nil, err
		}
		return it, nil
	}
}

func ionItem(v *ionValue) (types.Item, error) {
	it := make(types.Item, len(v.fields))
	for _, f := range v.fields {
		a, err := ionAV(f.v)
		if err != nil {
			return nil, err
		}
		it[f.name] = a
	}
	if err := types.ValidateItemSize(it); err != nil {
		return nil, classify(err)
	}
	return it, nil
}

func ionNum(s string) (string, error) {
	d, err := number.Parse(s)
	if err != nil {
		return "", &rowError{msg: err.Error(), fatal: err.Error() == number.MsgNotANumber}
	}
	return d.Canonical(), nil
}

func ionAV(v ionValue) (types.AV, error) {
	set := ""
	for _, a := range v.annots {
		switch a {
		case "$dynamodb_SS", "$dynamodb_NS", "$dynamodb_BS":
			set = a[len("$dynamodb_"):]
		}
	}
	if set != "" {
		if v.kind != ionList {
			return types.AV{}, &rowError{msg: "A set annotation on a value that is not a list", fatal: true}
		}
		if len(v.list) == 0 {
			return types.AV{}, &rowError{msg: "One or more parameter values were invalid: An " + map[string]string{"SS": "string", "NS": "number", "BS": "binary"}[set] + " set  may not be empty"}
		}
		seen := map[string]bool{}
		out := types.AV{Kind: types.KindFromString(set)}
		for _, e := range v.list {
			var key string
			switch {
			case set == "SS" && (e.kind == ionString || e.kind == ionSymbol):
				out.SS, key = append(out.SS, e.s), e.s
			case set == "NS" && e.kind == ionNumber:
				n, err := ionNum(e.s)
				if err != nil {
					return types.AV{}, err
				}
				out.NS, key = append(out.NS, n), n
			case set == "BS" && e.kind == ionBlob:
				out.BS, key = append(out.BS, e.blob), string(e.blob)
			default:
				return types.AV{}, &rowError{msg: "A set member of the wrong type", fatal: true}
			}
			if seen[key] {
				return types.AV{}, &rowError{msg: "Input collection contains duplicates"}
			}
			seen[key] = true
		}
		return out, nil
	}
	switch v.kind {
	case ionNull:
		return types.Null(), nil
	case ionBool:
		return types.Bool(v.b), nil
	case ionNumber:
		n, err := ionNum(v.s)
		if err != nil {
			return types.AV{}, err
		}
		return types.N(n), nil
	case ionString, ionSymbol:
		return types.S(v.s), nil
	case ionBlob:
		return types.B(v.blob), nil
	case ionList:
		l := make([]types.AV, 0, len(v.list))
		for _, e := range v.list {
			a, err := ionAV(e)
			if err != nil {
				return types.AV{}, err
			}
			l = append(l, a)
		}
		return types.L(l...), nil
	case ionStruct:
		m := make(map[string]types.AV, len(v.fields))
		for _, f := range v.fields {
			a, err := ionAV(f.v)
			if err != nil {
				return types.AV{}, err
			}
			m[f.name] = a
		}
		return types.M(m), nil
	}
	return types.AV{}, &rowError{msg: "Unsupported Ion value", fatal: true}
}

// ionParser is a recursive-descent reader of Ion text.
type ionParser struct {
	s string
	i int
}

const ionMaxDepth = 64

func (p *ionParser) eof() bool { return p.i >= len(p.s) }

func (p *ionParser) errf(format string, a ...any) error {
	return fmt.Errorf("Ion syntax error at offset %d: %s", p.i, fmt.Sprintf(format, a...))
}

// ws skips white space and comments.
func (p *ionParser) ws() {
	for p.i < len(p.s) {
		c := p.s[p.i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v':
			p.i++
		case strings.HasPrefix(p.s[p.i:], "//"):
			if j := strings.IndexByte(p.s[p.i:], '\n'); j >= 0 {
				p.i += j + 1
			} else {
				p.i = len(p.s)
			}
		case strings.HasPrefix(p.s[p.i:], "/*"):
			if j := strings.Index(p.s[p.i+2:], "*/"); j >= 0 {
				p.i += j + 4
			} else {
				p.i = len(p.s)
			}
		default:
			return
		}
	}
}

func isIdentStart(c byte) bool {
	return c == '_' || c == '$' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

func isIdentPart(c byte) bool { return isIdentStart(c) || c >= '0' && c <= '9' }

func (p *ionParser) ident() string {
	j := p.i
	for j < len(p.s) && isIdentPart(p.s[j]) {
		j++
	}
	id := p.s[p.i:j]
	p.i = j
	return id
}

// value reads one value with its annotations.
func (p *ionParser) value(depth int) (ionValue, error) {
	if depth > ionMaxDepth {
		return ionValue{}, p.errf("too deep")
	}
	var annots []string
	for {
		p.ws()
		if p.eof() {
			return ionValue{}, p.errf("unexpected end")
		}
		save := p.i
		var sym string
		var ok bool
		c := p.s[p.i]
		switch {
		case c == '\'' && !strings.HasPrefix(p.s[p.i:], "'''"):
			s, err := p.quoted('\'')
			if err != nil {
				return ionValue{}, err
			}
			sym, ok = s, true
		case isIdentStart(c):
			sym, ok = p.ident(), true
		}
		if ok {
			p.ws()
			if strings.HasPrefix(p.s[p.i:], "::") {
				p.i += 2
				annots = append(annots, sym)
				continue
			}
		}
		p.i = save
		break
	}
	v, err := p.bare(depth)
	v.annots = annots
	return v, err
}

func (p *ionParser) bare(depth int) (ionValue, error) {
	c := p.s[p.i]
	switch {
	case c == '{' && strings.HasPrefix(p.s[p.i:], "{{"):
		return p.lob()
	case c == '{':
		return p.structure(depth)
	case c == '[':
		return p.sequence(depth, '[', ']', ',')
	case c == '(':
		return p.sequence(depth, '(', ')', 0)
	case c == '"':
		s, err := p.quoted('"')
		return ionValue{kind: ionString, s: s}, err
	case strings.HasPrefix(p.s[p.i:], "'''"):
		s, err := p.long()
		return ionValue{kind: ionString, s: s}, err
	case c == '\'':
		s, err := p.quoted('\'')
		return ionValue{kind: ionSymbol, s: s}, err
	case isIdentStart(c):
		id := p.ident()
		switch id {
		case "true", "false":
			return ionValue{kind: ionBool, b: id == "true"}, nil
		case "null":
			if p.i < len(p.s) && p.s[p.i] == '.' {
				p.i++
				p.ident()
			}
			return ionValue{kind: ionNull}, nil
		case "nan":
			return ionValue{}, p.errf("nan is not a number")
		}
		return ionValue{kind: ionSymbol, s: id}, nil
	case c == '-' || c == '+' || c >= '0' && c <= '9':
		return p.num()
	}
	return ionValue{}, p.errf("unexpected %q", c)
}

func (p *ionParser) structure(depth int) (ionValue, error) {
	p.i++
	v := ionValue{kind: ionStruct}
	for {
		p.ws()
		if p.eof() {
			return v, p.errf("unterminated struct")
		}
		if p.s[p.i] == '}' {
			p.i++
			return v, nil
		}
		var name string
		var err error
		switch c := p.s[p.i]; {
		case c == '"':
			name, err = p.quoted('"')
		case strings.HasPrefix(p.s[p.i:], "'''"):
			name, err = p.long()
		case c == '\'':
			name, err = p.quoted('\'')
		case isIdentStart(c):
			name = p.ident()
		default:
			err = p.errf("bad field name")
		}
		if err != nil {
			return v, err
		}
		p.ws()
		if p.eof() || p.s[p.i] != ':' {
			return v, p.errf("expected ':'")
		}
		p.i++
		fv, err := p.value(depth + 1)
		if err != nil {
			return v, err
		}
		v.fields = append(v.fields, ionField{name: name, v: fv})
		p.ws()
		if !p.eof() && p.s[p.i] == ',' {
			p.i++
		} else if p.eof() || p.s[p.i] != '}' {
			return v, p.errf("expected ',' or '}'")
		}
	}
}

func (p *ionParser) sequence(depth int, open, close, sep byte) (ionValue, error) {
	p.i++
	v := ionValue{kind: ionList}
	for {
		p.ws()
		if p.eof() {
			return v, p.errf("unterminated list")
		}
		if p.s[p.i] == close {
			p.i++
			return v, nil
		}
		e, err := p.value(depth + 1)
		if err != nil {
			return v, err
		}
		v.list = append(v.list, e)
		p.ws()
		if sep == 0 {
			continue
		}
		if !p.eof() && p.s[p.i] == sep {
			p.i++
		} else if p.eof() || p.s[p.i] != close {
			return v, p.errf("expected '%c' or '%c'", sep, close)
		}
	}
}

func (p *ionParser) lob() (ionValue, error) {
	p.i += 2
	end := strings.Index(p.s[p.i:], "}}")
	if end < 0 {
		return ionValue{}, p.errf("unterminated blob")
	}
	body := strings.TrimSpace(p.s[p.i : p.i+end])
	p.i += end + 2
	if strings.HasPrefix(body, `"`) || strings.HasPrefix(body, "'''") { // clob
		q := ionParser{s: body}
		var s string
		var err error
		if body[0] == '"' {
			s, err = q.quoted('"')
		} else {
			s, err = q.long()
		}
		return ionValue{kind: ionBlob, blob: []byte(s)}, err
	}
	body = strings.Map(func(r rune) rune {
		if r == ' ' || r == '\n' || r == '\t' || r == '\r' {
			return -1
		}
		return r
	}, body)
	b, err := base64.StdEncoding.DecodeString(body)
	if err != nil {
		return ionValue{}, p.errf("invalid base64 blob")
	}
	return ionValue{kind: ionBlob, blob: b}, nil
}

// quoted reads a "string" or a 'symbol' with Ion escapes.
func (p *ionParser) quoted(q byte) (string, error) {
	p.i++
	var b strings.Builder
	for {
		if p.eof() {
			return "", p.errf("unterminated string")
		}
		c := p.s[p.i]
		switch {
		case c == q:
			p.i++
			return b.String(), nil
		case c == '\\':
			if err := p.escape(&b); err != nil {
				return "", err
			}
		case c == '\n' && q == '"':
			return "", p.errf("newline in string")
		default:
			r, n := utf8.DecodeRuneInString(p.s[p.i:])
			b.WriteRune(r)
			p.i += n
		}
	}
}

// long reads one or more adjacent ”'long strings”'.
func (p *ionParser) long() (string, error) {
	var b strings.Builder
	for strings.HasPrefix(p.s[p.i:], "'''") {
		p.i += 3
		for {
			if p.eof() {
				return "", p.errf("unterminated long string")
			}
			if strings.HasPrefix(p.s[p.i:], "'''") {
				p.i += 3
				break
			}
			if p.s[p.i] == '\\' {
				if err := p.escape(&b); err != nil {
					return "", err
				}
				continue
			}
			r, n := utf8.DecodeRuneInString(p.s[p.i:])
			b.WriteRune(r)
			p.i += n
		}
		save := p.i
		p.ws()
		if !strings.HasPrefix(p.s[p.i:], "'''") {
			p.i = save
		}
	}
	return b.String(), nil
}

func (p *ionParser) escape(b *strings.Builder) error {
	p.i++
	if p.eof() {
		return p.errf("bad escape")
	}
	c := p.s[p.i]
	p.i++
	simple := map[byte]string{'a': "\a", 'b': "\b", 't': "\t", 'n': "\n", 'f': "\f", 'r': "\r", 'v': "\v",
		'"': "\"", '\'': "'", '?': "?", '\\': "\\", '/': "/", '0': "\x00"}
	if s, ok := simple[c]; ok {
		b.WriteString(s)
		return nil
	}
	if c == '\n' {
		return nil // line continuation
	}
	size := map[byte]int{'x': 2, 'u': 4, 'U': 8}[c]
	if size == 0 || p.i+size > len(p.s) {
		return p.errf("bad escape")
	}
	v, err := strconv.ParseUint(p.s[p.i:p.i+size], 16, 32)
	if err != nil {
		return p.errf("bad escape")
	}
	p.i += size
	b.WriteRune(rune(v))
	return nil
}

// num reads an int, a decimal or a float and returns it as number text for
// number.Parse.
func (p *ionParser) num() (ionValue, error) {
	j := p.i
	for j < len(p.s) && strings.IndexByte("0123456789abcdefABCDEFxXoO.+-_dD", p.s[j]) >= 0 {
		j++
	}
	text := strings.ReplaceAll(p.s[p.i:j], "_", "")
	p.i = j
	if text == "+inf" || text == "-inf" {
		return ionValue{}, p.errf("infinity is not a number")
	}
	neg := strings.HasPrefix(text, "-")
	body := strings.TrimPrefix(text, "-")
	if len(body) > 2 && body[0] == '0' && (body[1] == 'x' || body[1] == 'X' || body[1] == 'b' || body[1] == 'B') {
		base := 16
		if body[1] == 'b' || body[1] == 'B' {
			base = 2
		}
		n, ok := new(big.Int).SetString(body[2:], base)
		if !ok {
			return ionValue{}, p.errf("bad integer %q", text)
		}
		if neg {
			n.Neg(n)
		}
		return ionValue{kind: ionNumber, s: n.String()}, nil
	}
	t := strings.NewReplacer("d", "E", "D", "E").Replace(text)
	if k := strings.IndexAny(t, "eE"); k > 0 && t[k-1] == '.' {
		t = t[:k-1] + t[k:]
	} else if strings.HasSuffix(t, ".") {
		t = t[:len(t)-1]
	}
	return ionValue{kind: ionNumber, s: t}, nil
}
