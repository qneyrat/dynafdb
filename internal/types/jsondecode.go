// Decoding of DynamoDB wire JSON ({"S":"x"}, {"M":{...}}, ...) into AV and
// Item, with DynamoDB's validation rules and check order (see doc.go).
//
// Decoding runs in two passes, like DynamoDB: the JSON is first read into a
// loose tree (syntax, JSON types and base64 are checked there, in document
// order, and fail with CodeSerialization), then the tree is validated depth
// first and converted to AV, the entries of a map in the order of a Java
// HashMap (package javamap).
//
// The first pass is done by one of two readers (see doc.go, "Two readers").

package types

import (
	"errors"
	"slices"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/qneyrat/dynafdb/internal/javamap"
	"github.com/qneyrat/dynafdb/internal/number"
)

// MaxNesting is the deepest L/M nesting an item attribute may have: the
// attribute value itself is level 1, so at most 31 L or M enclose each other
// (a scalar may sit at level 32). DynamoDB documents it as "32 levels".
const MaxNesting = 31

// MaxAttributeName is the longest attribute name or map key, in bytes of UTF-8
// (the service, measured by the ExtendDB suite,
// tests/test_attribute_name_limit_on_update.py; DynamoDB Local bounds only
// the names of ExpressionAttributeNames).
const MaxAttributeName = 65535

// TooDeep reports whether v nests more than MaxNesting lists and maps.
func TooDeep(v AV) bool { return deeper(v, MaxNesting) }

func deeper(v AV, n int) bool {
	if v.Kind != KindL && v.Kind != KindM {
		return false
	}
	if n == 0 {
		return true
	}
	for _, x := range v.L {
		if deeper(x, n-1) {
			return true
		}
	}
	for _, x := range v.M {
		if deeper(x, n-1) {
			return true
		}
	}
	return false
}

// standaloneNesting is the limit applied by AV.UnmarshalJSON to a value that
// is not inside an item (ExpressionAttributeValues): DynamoDB Local accepts one
// more level there and only rejects the resulting item later, with
// MsgNestingShort.
const standaloneNesting = MaxNesting + 1

// maxReadNesting is the nesting down to which a value past the limit is still
// read, so that a member of the wrong JSON type in it is reported first, as
// the service does (measured 100 levels down). Deeper, only the syntax is
// checked: this bounds the recursion.
const maxReadNesting = 1000

// maxSkipDepth bounds the recursion when skipping unknown JSON members, like
// encoding/json's own limit.
const maxSkipDepth = 10000

// UnmarshalJSON decodes and validates one attribute value as found in
// ExpressionAttributeValues and other places outside an item. JSON null is
// rejected with ReasonNullValue. On error *a is left unchanged.
func (a *AV) UnmarshalJSON(data []byte) error { return eitherReader(a.ReadBody, data) }

// UnmarshalJSON decodes and validates an item or a key. JSON null leaves a
// nil Item. On error *it is left unchanged.
func (it *Item) UnmarshalJSON(data []byte) error { return eitherReader(it.ReadBody, data) }

// eitherReader reads data with the first reader, then with the older one when
// the first cannot read it.
func eitherReader(read func([]byte, bool) error, data []byte) error {
	err := read(data, false)
	if te, ok := err.(*Error); ok && te.Code == CodeSerialization {
		return read(data, true)
	}
	return err
}

// ReadBody is UnmarshalJSON with one reader, the older one or the first: a
// request is read again as a whole with the older one when the first cannot
// read one of its values (package protocol).
func (a *AV) ReadBody(data []byte, older bool) error {
	v, err := parseAV(data, older, false)
	if err != nil {
		return err
	}
	*a = v
	return nil
}

// ReadBody is AV.ReadBody for an item or a key.
func (it *Item) ReadBody(data []byte, older bool) error {
	v, err := parseItem(data, older)
	if err != nil {
		return err
	}
	*it = v
	return nil
}

// ParseAV is AV.UnmarshalJSON as a function. Errors are *Error.
func ParseAV(data []byte) (a AV, err error) {
	err = a.UnmarshalJSON(data)
	return a, err
}

// ReadParameter reads a parameter of a PartiQL statement, always with the
// older reader's base64, and its numbers with number.ParseParameter.
func ReadParameter(data []byte) (AV, error) { return parseAV(data, true, true) }

func parseAV(data []byte, older, parameter bool) (AV, error) {
	p := parser{data: data, older: older}
	p.ws()
	if p.isNull() {
		if err := p.end(); err != nil {
			return AV{}, err
		}
		return AV{}, nullValueErr("", false)
	}
	n, err := p.node(0, standaloneNesting, false)
	if err != nil {
		return AV{}, err
	}
	if err := p.end(); err != nil {
		return AV{}, err
	}
	av, err := javaFirst(func(b builder) (AV, error) {
		b.parameter = parameter
		return b.build(n, 0, standaloneNesting)
	})
	if err != nil {
		return AV{}, markUntyped(err, []wentry{{node: n}})
	}
	return av, nil
}

// ParseItem is Item.UnmarshalJSON as a function. Errors are *Error.
func ParseItem(data []byte) (it Item, err error) {
	err = it.UnmarshalJSON(data)
	return it, err
}

// ParseFileItem reads an item of a file (ImportTable), which neither reader of
// requests reads: base64 is padded and valid, a BOOL is a JSON boolean, a null
// member of a BS is a serialization error.
func ParseFileItem(data []byte) (Item, error) {
	return (&parser{data: data, file: true}).item()
}

func parseItem(data []byte, older bool) (Item, error) {
	return (&parser{data: data, older: older}).item()
}

func (p *parser) item() (Item, error) {
	p.ws()
	if p.isNull() {
		return nil, p.end()
	}
	ents, err := p.entries(0, MaxNesting, false)
	if err != nil {
		return nil, err
	}
	if err := p.end(); err != nil {
		return nil, err
	}
	it, err := javaFirst(func(b builder) (Item, error) {
		it := make(Item, len(ents))
		return it, buildEntries(b, ents, it, 0, MaxNesting)
	})
	if err != nil {
		return nil, markUntyped(err, ents)
	}
	return it, nil
}

// Values is a map of standalone attribute values, such as
// ExpressionAttributeValues. Its UnmarshalJSON validates entries like
// AV.UnmarshalJSON and records the entry name in Error.Key, so
// Error.ClientMessage gives DynamoDB's ExpressionAttributeValues wording.
type Values map[string]AV

// UnmarshalJSON decodes and validates the entries. JSON null leaves a nil map.
// On a serialization error *v is left unchanged. On a validation error of an
// entry (the JSON itself is well formed), *v holds every entry name, each
// with a zero AV: DynamoDB checks the placeholder keys of
// ExpressionAttributeValues before their values in the single-item
// operations ('ExpressionAttributeValues contains invalid key: Syntax
// error; key: "b"' wins over an empty value of another entry;
// Engine.PrecheckItem reads the names).
func (v *Values) UnmarshalJSON(data []byte) error { return eitherReader(v.ReadBody, data) }

// ReadBody is AV.ReadBody for the entries.
func (v *Values) ReadBody(data []byte, older bool) error {
	m, ents, err := parseValues(data, older)
	if err != nil {
		if te, ok := err.(*Error); ok && te.Code == CodeValidation {
			keys := make(Values, len(ents))
			for _, e := range ents {
				keys[e.name] = AV{}
			}
			*v = keys
		}
		return err
	}
	*v = m
	return nil
}

// MarshalJSON encodes the entries with sorted keys; nil is null.
func (v Values) MarshalJSON() ([]byte, error) {
	if v == nil {
		return []byte("null"), nil
	}
	return appendMap(nil, v)
}

// ParseValues is Values.UnmarshalJSON as a function, but for the names left
// on an error. Validation errors are *Error with Key set to the faulty entry
// (an entry whose value is null fails with MsgNullValue without a name);
// serialization errors, found while reading, have no Key.
func ParseValues(data []byte) (Values, error) {
	var v Values
	if err := v.UnmarshalJSON(data); err != nil {
		return nil, err
	}
	return v, nil
}

func parseValues(data []byte, older bool) (Values, []wentry, error) {
	p := parser{data: data, older: older}
	p.ws()
	if p.isNull() {
		return nil, nil, p.end()
	}
	ents, err := p.entries(0, standaloneNesting, false)
	if err != nil {
		return nil, nil, err
	}
	if err := p.end(); err != nil {
		return nil, nil, err
	}
	vals, err := javaFirst(func(b builder) (Values, error) {
		ents := b.order(ents)
		// An entry that is not of one type is reported before the faults of the
		// others (the service, measured by the ExtendDB suite,
		// tests/test_query_value_shapes.py).
		if b.java {
			for _, e := range ents {
				if e.node != nil && untyped(e.node) {
					if _, err := b.build(e.node, 0, standaloneNesting); err != nil {
						return nil, inEntry(err, e.name)
					}
				}
			}
		}
		vals := make(Values, len(ents))
		for _, e := range ents {
			if e.node == nil {
				return nil, inEntry(nullValueErr("", false), e.name)
			}
			av, err := b.build(e.node, 0, standaloneNesting)
			if err != nil {
				return nil, inEntry(err, e.name)
			}
			vals[e.name] = av
		}
		return vals, nil
	})
	if err != nil {
		return nil, ents, markUntyped(err, ents)
	}
	return vals, ents, nil
}

// NumberFault returns the error of the first N or NS element of a well-formed
// attribute value that is not a number, at any depth: ParseAV does not look
// under the nesting limit. nil when there is none.
func NumberFault(data []byte) *Error {
	p := parser{data: data}
	e, _ := p.numberFault(0).(*Error)
	return e
}

func (p *parser) numberFault(depth int) error {
	p.ws()
	if depth > maxSkipDepth || p.peek() != '{' {
		return p.skip(depth)
	}
	return p.object(func(member string) error {
		check := func() error {
			if p.ws(); p.peek() != '"' {
				return p.skip(depth)
			}
			s, err := p.str()
			if err == nil {
				if _, err = number.Parse(s); err != nil {
					err = numberErr(err)
				}
			}
			return err
		}
		switch c := p.peek(); {
		case member == "N":
			return check()
		case member == "NS" && c == '[':
			return p.array(check)
		case member == "L" && c == '[':
			return p.array(func() error { return p.numberFault(depth + 1) })
		case member == "M" && c == '{':
			return p.object(func(string) error { return p.numberFault(depth + 1) })
		}
		return p.skip(depth)
	})
}

// inEntry names the entry an error of build, a fresh *Error, is about.
func inEntry(err error, key string) error {
	if te, ok := err.(*Error); ok {
		te.Key = key
	}
	return err
}

// wstr is a set element that may be JSON null.
type wstr struct {
	s    string
	null bool
}

// wentry is an object member: a map entry or an item attribute. node is nil
// for JSON null.
type wentry struct {
	name string
	node *wnode
}

// wnode is one attribute value as read from JSON, before validation.
type wnode struct {
	present uint16 // bit k set when member Kind(k) was given a non-null value
	unknown bool   // a member that names no Kind
	deepL   bool   // L beyond the nesting limit: contents skipped
	deepM   bool   // M beyond the nesting limit: contents skipped
	s, n    string
	b       []byte
	ss, ns  []wstr
	bs      [][]byte
	bsNull  bool // bs has a null element
	null    bool
	boolean bool
	l       []*wnode
	m       []wentry
}

func (n *wnode) has(k Kind) bool { return n.present&(1<<k) != 0 }

type parser struct {
	data  []byte
	i     int
	older bool // the older reader
	file  bool // ParseFileItem
}

// first reports whether p is the first reader of requests, which stops at an
// unknown member, a null member and a null set element.
func (p *parser) first() bool { return !p.older && !p.file }

// errOlderReader makes the caller read the value again with the older reader.
// It never leaves the server: that reader takes whatever stopped the first.
var errOlderReader = syntaxErr("a value for the older reader")

func (p *parser) ws() {
	for p.i < len(p.data) {
		switch p.data[p.i] {
		case ' ', '\t', '\n', '\r':
			p.i++
		default:
			return
		}
	}
}

func (p *parser) errAt(what string) *Error {
	return syntaxErr("invalid JSON: " + what + " at offset " + strconv.Itoa(p.i))
}

// end checks that only whitespace remains.
func (p *parser) end() error {
	p.ws()
	if p.i != len(p.data) {
		return p.errAt("unexpected data after value")
	}
	return nil
}

func (p *parser) peek() byte {
	if p.i < len(p.data) {
		return p.data[p.i]
	}
	return 0
}

// isNull consumes a JSON null if one starts here.
func (p *parser) isNull() bool {
	if len(p.data)-p.i >= 4 && string(p.data[p.i:p.i+4]) == "null" {
		p.i += 4
		return true
	}
	return false
}

func (p *parser) expect(c byte) error {
	p.ws()
	if p.peek() != c {
		return p.errAt("expected '" + string(c) + "'")
	}
	p.i++
	return nil
}

// boolean reads true or false.
func (p *parser) boolean() (bool, bool) {
	rest := p.data[p.i:]
	switch {
	case len(rest) >= 4 && string(rest[:4]) == "true":
		p.i += 4
		return true, true
	case len(rest) >= 5 && string(rest[:5]) == "false":
		p.i += 5
		return false, true
	}
	return false, false
}

// object iterates over the members of a JSON object; the cursor is on '{'.
// fn is called with the cursor on the member value.
func (p *parser) object(fn func(name string) error) error {
	if err := p.expect('{'); err != nil {
		return err
	}
	p.ws()
	if p.peek() == '}' {
		p.i++
		return nil
	}
	for {
		p.ws()
		if p.peek() != '"' {
			return p.errAt("expected member name")
		}
		name, err := p.str()
		if err != nil {
			return err
		}
		if err := p.expect(':'); err != nil {
			return err
		}
		p.ws()
		if err := fn(name); err != nil {
			return err
		}
		p.ws()
		switch p.peek() {
		case ',':
			p.i++
		case '}':
			p.i++
			return nil
		default:
			return p.errAt("expected ',' or '}'")
		}
	}
}

// array iterates over the elements of a JSON array; the cursor is on '['.
func (p *parser) array(fn func() error) error {
	if err := p.expect('['); err != nil {
		return err
	}
	p.ws()
	if p.peek() == ']' {
		p.i++
		return nil
	}
	for {
		p.ws()
		if err := fn(); err != nil {
			return err
		}
		p.ws()
		switch p.peek() {
		case ',':
			p.i++
		case ']':
			p.i++
			return nil
		default:
			return p.errAt("expected ',' or ']'")
		}
	}
}

// entries reads an item or map object. Duplicate names keep the position of
// their first occurrence and the value of the last one (DynamoDB Local).
// depth is the number of L/M enclosing the values.
// entry says the object is itself an entry of a map or a list.
func (p *parser) entries(depth, max int, entry bool) ([]wentry, error) {
	if c := p.peek(); c != '{' {
		return nil, syntaxErr(WrongJSONContainer(c, entry))
	}
	var ents []wentry
	var index map[string]int
	err := p.object(func(name string) error {
		var n *wnode
		if !p.isNull() {
			var err error
			if n, err = p.node(depth, max, true); err != nil {
				return err
			}
		}
		if i, ok := lookup(ents, index, name); ok {
			ents[i].node = n
			return nil
		}
		ents = append(ents, wentry{name, n})
		if index != nil {
			index[name] = len(ents) - 1
		} else if len(ents) > 16 {
			index = make(map[string]int, 2*len(ents))
			for i, e := range ents {
				index[e.name] = i
			}
		}
		return nil
	})
	return ents, err
}

func lookup(ents []wentry, index map[string]int, name string) (int, bool) {
	if index != nil {
		i, ok := index[name]
		return i, ok
	}
	for i := range ents {
		if ents[i].name == name {
			return i, true
		}
	}
	return 0, false
}

// node reads one attribute value object. depth is the number of L/M that
// enclose it; its own L or M is level depth+1. entry says it is an entry of a
// map or a list.
func (p *parser) node(depth, max int, entry bool) (*wnode, error) {
	if c := p.peek(); c != '{' {
		return nil, syntaxErr(WrongJSONContainer(c, entry))
	}
	n := &wnode{}
	err := p.object(func(member string) error {
		k := KindFromString(member)
		if k == KindInvalid {
			if p.first() {
				return errOlderReader
			}
			n.unknown = true
			return p.skip(0)
		}
		if p.isNull() {
			if p.first() {
				return errOlderReader
			}
			n.unknown = true
			n.present &^= 1 << k
			return nil
		}
		n.present |= 1 << k
		n.deepL = n.deepL && k != KindL // a later duplicate member replaces it
		n.deepM = n.deepM && k != KindM
		switch k {
		case KindS, KindN, KindB:
			s, err := p.scalar(k)
			if err != nil {
				return err
			}
			switch k {
			case KindS:
				n.s = s
			case KindN:
				n.n = s
			default:
				if n.b, err = p.base64(s); err != nil {
					return err
				}
			}
		case KindSS, KindNS, KindBS:
			if c := p.peek(); c != '[' {
				return syntaxErr(WrongJSONContainer(c, false))
			}
			var elems []wstr
			var bins [][]byte
			n.bsNull = n.bsNull && k != KindBS
			err := p.array(func() error {
				if p.isNull() {
					if p.first() {
						return errOlderReader
					}
					if k == KindBS {
						if p.file {
							return syntaxErr("null binary set element")
						}
						n.bsNull = true
						bins = append(bins, nil)
						return nil
					}
					elems = append(elems, wstr{null: true})
					return nil
				}
				s, err := p.scalar(k)
				if err != nil {
					return err
				}
				if k == KindBS {
					b, err := p.base64(s)
					if err != nil {
						return err
					}
					bins = append(bins, b)
					return nil
				}
				elems = append(elems, wstr{s: s})
				return nil
			})
			if err != nil {
				return err
			}
			switch k {
			case KindSS:
				n.ss = elems
			case KindNS:
				n.ns = elems
			default:
				n.bs = bins
			}
		case KindBOOL, KindNULL:
			v, err := p.lenientBoolean()
			if err != nil {
				return err
			}
			if k == KindBOOL {
				n.boolean = v
			} else {
				n.null = v
			}
		case KindL:
			if c := p.peek(); c != '[' {
				return syntaxErr(WrongJSONContainer(c, false))
			}
			if depth+1 > max {
				n.deepL = true
				n.l = nil
				if p.file || depth >= maxReadNesting {
					return p.skip(0)
				}
				return p.array(func() error {
					if p.isNull() {
						return nil
					}
					_, err := p.node(depth+1, max, true)
					return err
				})
			}
			var l []*wnode
			err := p.array(func() error {
				if p.isNull() {
					l = append(l, nil)
					return nil
				}
				c, err := p.node(depth+1, max, true)
				l = append(l, c)
				return err
			})
			if err != nil {
				return err
			}
			n.l = l
		case KindM:
			if c := p.peek(); c != '{' {
				return syntaxErr(WrongJSONContainer(c, false))
			}
			if depth+1 > max {
				n.deepM = true
				n.m = nil
				if p.file || depth >= maxReadNesting {
					return p.skip(0)
				}
				_, err := p.entries(depth+1, max, false)
				return err
			}
			ents, err := p.entries(depth+1, max, false)
			if err != nil {
				return err
			}
			n.m = ents
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return n, nil
}

// scalar reads the string an S, N, B or an element of a set must be.
func (p *parser) scalar(k Kind) (string, error) {
	if c := p.peek(); c != '"' {
		want := "String"
		if k == KindB || k == KindBS {
			want = ""
		}
		return "", syntaxErr(WrongJSONType(c, want))
	}
	return p.str()
}

func (p *parser) base64(s string) ([]byte, error) {
	if p.file {
		return decodeFileBase64(s)
	}
	if p.older {
		return DecodeBase64Older(s)
	}
	b, ok := DecodeBase64(s)
	if !ok {
		return nil, syntaxErr("")
	}
	return b, nil
}

// lenientBoolean reads the value of a BOOL or a NULL; the older reader also
// takes some strings.
func (p *parser) lenientBoolean() (bool, error) {
	if v, ok := p.boolean(); ok {
		return v, nil
	}
	if c := p.peek(); c != '"' {
		return false, syntaxErr(WrongJSONType(c, "Boolean"))
	}
	s, err := p.str()
	if err != nil {
		return false, err
	}
	if v, ok := ParseBool(s); ok && p.older {
		return v, nil
	}
	return false, syntaxErr(MsgUnexpectedToken)
}

// str reads a JSON string; the cursor is on '"'. Invalid UTF-8 and lone
// surrogates become U+FFFD, as with encoding/json.
func (p *parser) str() (string, error) {
	start := p.i + 1
	for i := start; i < len(p.data); i++ {
		c := p.data[i]
		if c == '"' {
			p.i = i + 1
			return string(p.data[start:i]), nil
		}
		if c == '\\' || c < 0x20 || c >= utf8.RuneSelf {
			return p.strSlow(start, i)
		}
	}
	p.i = len(p.data)
	return "", p.errAt("unterminated string")
}

func (p *parser) strSlow(start, i int) (string, error) {
	buf := make([]byte, i-start, i-start+16)
	copy(buf, p.data[start:i])
	d := p.data
	for i < len(d) {
		c := d[i]
		switch {
		case c == '"':
			p.i = i + 1
			return string(buf), nil
		case c < 0x20:
			p.i = i
			return "", p.errAt("control character in string")
		case c == '\\':
			if i+1 >= len(d) {
				p.i = i
				return "", p.errAt("unterminated string")
			}
			e := d[i+1]
			i += 2
			switch e {
			case '"', '\\', '/':
				buf = append(buf, e)
			case 'b':
				buf = append(buf, '\b')
			case 'f':
				buf = append(buf, '\f')
			case 'n':
				buf = append(buf, '\n')
			case 'r':
				buf = append(buf, '\r')
			case 't':
				buf = append(buf, '\t')
			case 'u':
				r, ok := hex4(d, i)
				if !ok {
					p.i = i
					return "", p.errAt("invalid \\u escape")
				}
				i += 4
				if utf16.IsSurrogate(r) {
					r2, ok := rune(-1), false
					if i+6 <= len(d) && d[i] == '\\' && d[i+1] == 'u' {
						r2, ok = hex4(d, i+2)
					}
					if dec := utf16.DecodeRune(r, r2); ok && dec != utf8.RuneError {
						r = dec
						i += 6
					} else {
						r = utf8.RuneError
					}
				}
				buf = utf8.AppendRune(buf, r)
			default:
				p.i = i - 1
				return "", p.errAt("invalid escape")
			}
		case c < utf8.RuneSelf:
			buf = append(buf, c)
			i++
		default:
			r, size := utf8.DecodeRune(d[i:])
			if r == utf8.RuneError && size == 1 {
				buf = utf8.AppendRune(buf, utf8.RuneError)
			} else {
				buf = append(buf, d[i:i+size]...)
			}
			i += size
		}
	}
	p.i = len(d)
	return "", p.errAt("unterminated string")
}

func hex4(d []byte, i int) (rune, bool) {
	if i+4 > len(d) {
		return 0, false
	}
	var r rune
	for _, c := range d[i : i+4] {
		switch {
		case c >= '0' && c <= '9':
			c -= '0'
		case c >= 'a' && c <= 'f':
			c = c - 'a' + 10
		case c >= 'A' && c <= 'F':
			c = c - 'A' + 10
		default:
			return 0, false
		}
		r = r<<4 | rune(c)
	}
	return r, true
}

// skip reads and discards any JSON value, checking its syntax.
func (p *parser) skip(depth int) error {
	if depth > maxSkipDepth {
		return p.errAt("nesting too deep")
	}
	p.ws()
	switch c := p.peek(); {
	case c == '{':
		return p.object(func(string) error { return p.skip(depth + 1) })
	case c == '[':
		return p.array(func() error { return p.skip(depth + 1) })
	case c == '"':
		_, err := p.str()
		return err
	case c == 't' || c == 'f':
		if _, ok := p.boolean(); !ok {
			return p.errAt("invalid literal")
		}
		return nil
	case c == 'n':
		if !p.isNull() {
			return p.errAt("invalid literal")
		}
		return nil
	case c == '-' || (c >= '0' && c <= '9'):
		return p.number()
	}
	return p.errAt("unexpected character")
}

// number skips a JSON number.
func (p *parser) number() error {
	d, i := p.data, p.i
	if i < len(d) && d[i] == '-' {
		i++
	}
	switch {
	case i < len(d) && d[i] == '0':
		i++
	case i < len(d) && d[i] >= '1' && d[i] <= '9':
		for i < len(d) && d[i] >= '0' && d[i] <= '9' {
			i++
		}
	default:
		p.i = i
		return p.errAt("invalid number")
	}
	if i < len(d) && d[i] == '.' {
		i++
		j := i
		for i < len(d) && d[i] >= '0' && d[i] <= '9' {
			i++
		}
		if i == j {
			p.i = i
			return p.errAt("invalid number")
		}
	}
	if i < len(d) && (d[i] == 'e' || d[i] == 'E') {
		i++
		if i < len(d) && (d[i] == '+' || d[i] == '-') {
			i++
		}
		j := i
		for i < len(d) && d[i] >= '0' && d[i] <= '9' {
			i++
		}
		if i == j {
			p.i = i
			return p.errAt("invalid number")
		}
	}
	p.i = i
	return nil
}

// builder validates the tree and converts it.
type builder struct {
	java      bool // visit the entries of a map in the order of a Java HashMap
	parameter bool // a parameter of a PartiQL statement
}

func (b builder) number(s string) (number.Decimal, error) {
	if b.parameter {
		return number.ParseParameter(s)
	}
	return number.Parse(s)
}

// javaFirst builds a value in document order, which is enough when it is
// valid, and again in the order of the service to find the fault it names.
func javaFirst[T any](build func(builder) (T, error)) (T, error) {
	v, err := build(builder{})
	if err != nil {
		return build(builder{java: true})
	}
	return v, nil
}

func (b builder) order(ents []wentry) []wentry {
	if !b.java || len(ents) < 2 {
		return ents
	}
	names := make([]string, len(ents))
	nodes := make(map[string]*wnode, len(ents))
	for i, e := range ents {
		names[i], nodes[e.name] = e.name, e.node
	}
	out := make([]wentry, len(ents))
	for i, name := range javamap.Order(names) {
		out[i] = wentry{name, nodes[name]}
	}
	return out
}

// build validates n and converts it, in the service's order: SS, N, NS, BS,
// M, L, NULL, then the count of data types (measured by the ExtendDB suite,
// tests/test_query_value_shapes.py; DynamoDB Local has N before SS). depth is
// the number of L/M that enclose n.
func (b builder) build(n *wnode, depth, max int) (AV, error) {
	var av AV
	if n.has(KindSS) {
		ss, err := buildSS(n.ss)
		if err != nil {
			return AV{}, err
		}
		av.SS = ss
	}
	if n.has(KindN) {
		d, err := b.number(n.n)
		if err != nil {
			return AV{}, numberErr(err)
		}
		av.N = d.Canonical()
	}
	if n.has(KindNS) {
		ns, err := b.buildNS(n.ns)
		if err != nil {
			return AV{}, err
		}
		av.NS = ns
	}
	if n.has(KindBS) {
		if len(n.bs) == 0 {
			return AV{}, validationErr(ReasonEmptySet, MsgEmptyBS)
		}
		if n.bsNull {
			return AV{}, validationErr(ReasonNullSetMember, MsgNullBSMember)
		}
		if hasDuplicateBytes(n.bs) {
			return AV{}, duplicatesBSErr(n.bs)
		}
		av.BS = n.bs
	}
	if n.has(KindM) {
		if n.deepM {
			return AV{}, validationErr(ReasonNesting, MsgNesting)
		}
		m := make(map[string]AV, len(n.m))
		if err := buildEntries(b, n.m, m, depth+1, max); err != nil {
			return AV{}, err
		}
		av.M = m
	}
	if n.has(KindL) {
		if n.deepL {
			return AV{}, validationErr(ReasonNesting, MsgNesting)
		}
		l := make([]AV, len(n.l))
		for i, c := range n.l {
			if c == nil {
				return AV{}, nullValueErr("", false)
			}
			v, err := b.build(c, depth+1, max)
			if err != nil {
				return AV{}, err
			}
			l[i] = v
		}
		av.L = l
	}
	if n.has(KindNULL) && !n.null {
		return AV{}, validationErr(ReasonNullNotTrue, MsgNullNotTrue)
	}
	switch count := popcount(n.present); {
	case count == 0:
		return AV{}, validationErr(ReasonEmptyValue, MsgEmptyValue)
	case count > 1:
		return AV{}, validationErr(ReasonMultipleTypes, MsgMultipleTypes)
	}
	for k := KindS; k <= KindM; k++ {
		if n.has(k) {
			av.Kind = k
		}
	}
	switch av.Kind {
	case KindS:
		av.S = n.s
	case KindB:
		av.B = n.b
	case KindBOOL:
		av.BOOL = n.boolean
	case KindNULL:
		av.BOOL = true // as Null() does
	}
	return av, nil
}

// buildEntries validates object members into dst. depth is the number of L/M
// that enclose the values.
func buildEntries[M ~map[string]AV](b builder, ents []wentry, dst M, depth, max int) error {
	for _, e := range b.order(ents) {
		// The value is checked, recursively, before its name:
		// {"":{}} is MsgEmptyValue and {"":null} names "" as the null one.
		if e.node == nil {
			return nullValueErr(e.name, true)
		}
		v, err := b.build(e.node, depth, max)
		if err != nil {
			return err
		}
		if e.name == "" {
			return validationErr(ReasonEmptyName, MsgEmptyName)
		}
		if len(e.name) > MaxAttributeName {
			return validationErr(ReasonNameTooLarge, MsgNameTooLarge)
		}
		dst[e.name] = v
	}
	return nil
}

// markUntyped sets Untyped on the *Error found in ents when one of them is
// not of one type, whichever value the error is about.
func markUntyped(err error, ents []wentry) error {
	if te, ok := err.(*Error); ok && te.Code == CodeValidation {
		te.Untyped = slices.ContainsFunc(ents, func(e wentry) bool { return e.node == nil || untyped(e.node) })
	}
	return err
}

// untyped reports whether n, or a value inside it, does not have exactly one
// data type: null, none, several, or an unknown member.
func untyped(n *wnode) bool {
	return n.unknown || popcount(n.present) != 1 ||
		slices.ContainsFunc(n.l, func(c *wnode) bool { return c == nil || untyped(c) }) ||
		slices.ContainsFunc(n.m, func(e wentry) bool { return e.node == nil || untyped(e.node) })
}

func popcount(x uint16) int {
	c := 0
	for ; x != 0; x &= x - 1 {
		c++
	}
	return c
}

func numberErr(err error) *Error {
	e := validationErr(ReasonNumber, err.Error())
	var ne *number.Error
	if errors.As(err, &ne) && ne.NotANumber {
		e.NotANumber = true
		// In the ExpressionAttributeValues wording the value is echoed as
		// sent, and an empty one leaves nothing after the sentence.
		e.inValues = number.MsgNotANumber
		if ne.Value != "" {
			e.inValues += ": " + ne.Value
		}
	}
	return e
}

// buildSS checks emptiness, then null members, then duplicates (the list is
// echoed in the message).
func buildSS(elems []wstr) ([]string, error) {
	if len(elems) == 0 {
		return nil, validationErr(ReasonEmptySet, MsgEmptySS)
	}
	out := make([]string, len(elems))
	for i, e := range elems {
		if e.null {
			return nil, validationErr(ReasonNullSetMember, MsgNullSSMember)
		}
		out[i] = e.s
	}
	seen := make(map[string]struct{}, len(out))
	for _, s := range out {
		if _, dup := seen[s]; dup {
			return nil, duplicatesSSErr(out)
		}
		seen[s] = struct{}{}
	}
	return out, nil
}

// buildNS checks emptiness, then each element in order: parse (null is not a
// number), then duplicate of an earlier element by numeric value.
func (b builder) buildNS(elems []wstr) ([]string, error) {
	if len(elems) == 0 {
		return nil, validationErr(ReasonEmptySet, MsgEmptyNS)
	}
	out := make([]string, len(elems))
	seen := make(map[string]struct{}, len(elems))
	for i, e := range elems {
		if e.null {
			return nil, validationErr(ReasonNullSetMember, MsgNullNSMember)
		}
		d, err := b.number(e.s)
		if err != nil {
			return nil, numberErr(err)
		}
		c := d.Canonical()
		if _, dup := seen[c]; dup {
			return nil, validationErr(ReasonDuplicates, MsgDuplicatesNS)
		}
		seen[c] = struct{}{}
		out[i] = c
	}
	return out, nil
}

func hasDuplicateBytes(bs [][]byte) bool {
	seen := make(map[string]struct{}, len(bs))
	for _, b := range bs {
		if _, dup := seen[string(b)]; dup {
			return true
		}
		seen[string(b)] = struct{}{}
	}
	return false
}
