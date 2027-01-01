package types

import (
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

// The bytes or the text the service gives a B value, by its first reader and
// by the older one (ExtendDB suite, tests/test_binary_base64.py).
func TestDecodeBase64(t *testing.T) {
	const refused = "refused"
	for _, c := range []struct{ in, first, older string }{
		{"", "", ""},
		{"YWJj", "616263", "616263"},
		{"YQ==", "61", "61"},
		{"YWE=", "6161", "6161"},
		{"YQ", "61", msgBase64Length + "2"},
		{"YQ=", "61", msgBase64Length + "3"},
		{"YWJjZA", "61626364", msgBase64Length + "6"},
		{"a", refused, msgBase64Short},
		{"=", refused, msgBase64Short},
		{"==", refused, "none"},
		{"===", refused, msgBase64Length + "3"},
		{"====", refused, msgBase64Last},
		{"YQ==\n", refused, msgBase64Length + "5"},
		{"YQ==\n   ", refused, "none"},
		{"YQ===", refused, msgBase64Length + "5"},
		{"YR==", refused, msgBase64Last},
		{"YWF=", refused, msgBase64Last},
		{"Y===", refused, msgBase64Last},
		{"YWJj====", refused, msgBase64Last},
		{"YQ======", refused, "none"},
		{"YQ==YQ==", refused, "none"},
		{"-_-_", refused, "none"},
		{"!!==", refused, "none"},
		{"Y=QA", refused, "none"},
		{"Y=Q=", refused, "fff4"},
		{"//Q=", "fff4", "fff4"},
		{"Y(Q=", refused, "fff4"},
		{"Y\x7fQ=", refused, "fff4"},
		{"Y'Q=", refused, "none"},
		{"Y\u00e9=", refused, "none"},
		{"YWJjY=Q=", refused, "616263fff4"},
		{"=YQ=", refused, "fd84"},
		{"=A==", refused, "fc"},
		{"YQ,=", refused, msgBase64Last},
		{"YW-jYQ,=", refused, "none"},
	} {
		got := refused
		if b, ok := DecodeBase64(c.in); ok {
			got = hex.EncodeToString(b)
		}
		if got != c.first {
			t.Errorf("DecodeBase64(%q) = %s, want %s", c.in, got, c.first)
		}
		b, err := DecodeBase64Older(c.in)
		got = hex.EncodeToString(b)
		var te *Error
		if errors.As(err, &te) {
			if got = te.Message; got == "" {
				got = "none"
			}
			if te.Code != CodeSerialization {
				t.Errorf("%q: %s", c.in, te.Code)
			}
		}
		if got != c.older {
			t.Errorf("DecodeBase64Older(%q) = %s, want %s", c.in, got, c.older)
		}
	}
}

// What the older reader accepts holds as many bytes as the first one gives.
func TestBase64Readers(t *testing.T) {
	for n := range 40 {
		s := string(appendBase64(nil, []byte(strings.Repeat("x\xff", n)[:n])))
		s = s[1 : len(s)-1]
		a, ok := DecodeBase64(s)
		b, err := DecodeBase64Older(s)
		if !ok || err != nil || string(a) != string(b) || len(a) != n {
			t.Errorf("%d bytes %q: %x %v, %x %v", n, s, a, ok, b, err)
		}
	}
}

func TestParseBool(t *testing.T) {
	for s, want := range map[string]string{
		"true": "true", "TRUE": "true", "T": "true", "1": "true", "false": "false", "no": "false", "0": "false",
		"x": "", "on": "", "yes": "", "": "", "falsey": "", strings.Repeat("t", 100): "",
	} {
		got := ""
		if v, ok := ParseBool(s); ok {
			got = map[bool]string{true: "true", false: "false"}[v]
		}
		if got != want {
			t.Errorf("%q: got %q, want %q", s, got, want)
		}
	}
}

// A file to import is read strictly: what only a request may leave out ends
// the file.
func TestParseFileItem(t *testing.T) {
	it, err := ParseFileItem([]byte(`{"b":{"B":" AAE= "},"e":{"B":""},"s":{"BS":["AA=="]},"t":{"BOOL":true}}`))
	if err != nil || string(it["b"].B) != "\x00\x01" || it["e"].B == nil {
		t.Fatalf("%v, %v", it, err)
	}
	for _, in := range []string{`{"b":{"B":"AAE"}}`, `{"b":{"B":"Y=Q="}}`, `{"b":{"B":"AA\n=="}}`, `{"b":{"BS":[null]}}`, `{"b":{"BOOL":"true"}}`, `{"b":{"S":1}}`} {
		var te *Error
		if _, err := ParseFileItem([]byte(in)); !errors.As(err, &te) || te.Reason != ReasonSyntax {
			t.Errorf("%s: %v", in, err)
		}
	}
}

// A member of the wrong JSON type is reported before the nesting of the value
// that holds it, as far down as values are read.
func TestTypeUnderNesting(t *testing.T) {
	deep := func(levels int, leaf string) []byte {
		return []byte(`{"a":` + strings.Repeat(`{"M":{"n":`, levels) + leaf + strings.Repeat(`}}`, levels) + `}`)
	}
	for _, c := range []struct {
		levels int
		leaf   string
		reason Reason
	}{
		{31, `{"S":"x"}`, 0},
		{100, `{"S":"x"}`, ReasonNesting},
		{100, `{"S":5}`, ReasonSyntax},
		{100, `{"L":[{"B":"!"}]}`, ReasonSyntax},
		{4000, `{"S":5}`, ReasonNesting},
	} {
		_, err := ParseItem(deep(c.levels, c.leaf))
		var te *Error
		if errors.As(err, &te); (te == nil) != (c.reason == 0) || te != nil && te.Reason != c.reason {
			t.Errorf("%d levels of %s: %v", c.levels, c.leaf, err)
		}
	}
}

// Values the first reader leaves to the older one, which reads them: ExtendDB
// suite, tests/python/test_batch.py (null_ss_member, unknown_null_member).
func TestFirstReaderStops(t *testing.T) {
	for _, c := range []struct{ value, older string }{
		{`{"S":"a","X":null}`, ""},
		{`{"S":"a","X":[1]}`, ""},
		{`{"M":{"a":{"S":"b","X":null}}}`, ""},
		{`{"SS":["a",null]}`, MsgNullSSMember},
		{`{"X":null}`, MsgEmptyValue},
	} {
		var a AV
		var te *Error
		if err := a.ReadBody([]byte(c.value), false); !errors.As(err, &te) || te.Code != CodeSerialization {
			t.Errorf("%s: the first reader answered %v", c.value, err)
		}
		msg := ""
		if err := a.ReadBody([]byte(c.value), true); errors.As(err, &te) {
			msg = te.Message
		} else if err != nil {
			msg = err.Error()
		}
		if msg != c.older {
			t.Errorf("%s: the older reader answered %q, want %q", c.value, msg, c.older)
		}
	}
}
