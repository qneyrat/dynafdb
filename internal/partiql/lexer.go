package partiql

import (
	"fmt"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/qneyrat/dynafdb/internal/number"
)

// Pos is the 1-based line, column and length (in characters) of a token,
// written "line:column:length" in the service's messages.
type Pos struct {
	Line, Col, Len int
}

func (p Pos) String() string { return fmt.Sprintf("%d:%d:%d", p.Line, p.Col, p.Len) }

// tokKind is the kind of a token.
type tokKind uint8

const (
	tEOF    tokKind = iota
	tWord           // unquoted word (keyword or name)
	tQuoted         // "quoted identifier"
	tString         // 'string'
	tNumber         // 12, 1.5, .5e3
	tIon            // `ion`
	tParam          // ?
	tPunct          // operators and brackets: text in tok.text
)

type token struct {
	kind tokKind
	text string // word, identifier, string content, number text, ion text or punctuation
	pos  Pos
	off  int  // byte offset in the statement
	at   bool // a word written @name
}

// lexError is a statement the lexer cannot read: the service answers it
// with the bare syntax error.
type lexError struct{ msg string }

func (e *lexError) Error() string { return e.msg }

// lex splits a statement into tokens. Comments (-- to the end of the line,
// /* ... */) and whitespace are skipped.
func lex(src string) ([]token, error) {
	var out []token
	line, col := 1, 1
	i := 0
	advance := func(n int) { // n bytes on the current line
		col += utf8.RuneCountInString(src[i : i+n])
		i += n
	}
	for i < len(src) {
		c := src[i]
		switch {
		case c == '\n':
			line++
			col = 1
			i++
			continue
		case c == ' ' || c == '\t' || c == '\r' || c == '\f' || c == '\v' || (c >= 0x1c && c <= 0x1f):
			advance(1)
			continue
		case c >= 0x80:
			// Unicode whitespace the service skips (Java's
			// Character.isWhitespace: U+2028, U+3000...).
			if r, n := utf8.DecodeRuneInString(src[i:]); IsJavaSpace(r) {
				advance(n)
				continue
			}
		case strings.HasPrefix(src[i:], "--"):
			j := strings.IndexByte(src[i:], '\n')
			if j < 0 {
				j = len(src) - i
			}
			advance(j)
			continue
		case strings.HasPrefix(src[i:], "/*"):
			j := strings.Index(src[i+2:], "*/")
			if j < 0 {
				return nil, &lexError{"unterminated comment"}
			}
			for k := i; k < i+2+j+2; {
				r, n := utf8.DecodeRuneInString(src[k:])
				if r == '\n' {
					line++
					col = 1
				} else {
					col++
				}
				k += n
			}
			i += 2 + j + 2
			continue
		}
		off := i
		emit := func(k tokKind, text string, n int) {
			startLine := line
			startCol := col
			// count characters (and lines) of the token
			chars := 0
			for k2 := i; k2 < i+n; {
				r, sz := utf8.DecodeRuneInString(src[k2:])
				chars++
				if r == '\n' {
					line++
					col = 1
				} else {
					col++
				}
				k2 += sz
			}
			i += n
			out = append(out, token{kind: k, text: text, pos: Pos{Line: startLine, Col: startCol, Len: chars}, off: off})
		}
		switch {
		case isWordStart(c):
			j := i + 1
			for j < len(src) && isWordPart(src[j]) {
				j++
			}
			emit(tWord, src[i:j], j-i)
		case c == '@' && i+1 < len(src) && isWordStart(src[i+1]):
			// "@n" reads as the word n.
			j := i + 2
			for j < len(src) && isWordPart(src[j]) {
				j++
			}
			emit(tWord, src[i+1:j], j-i)
			out[len(out)-1].at = true
		case c == '"' || c == '\'' || c == '`':
			text, n, ok := quoted(src[i:], c)
			if !ok {
				return nil, &lexError{"unterminated quote"}
			}
			k := tQuoted
			switch c {
			case '\'':
				k = tString
			case '`':
				k = tIon
			}
			emit(k, text, n)
		case isDigit(c) || (c == '.' && i+1 < len(src) && isDigit(src[i+1])):
			n, ok := lexNumber(src[i:])
			if !ok {
				return nil, &lexError{"bad number"}
			}
			// A number whose exponent or scale does not fit 32 bits does
			// not lex (the service's lexer reads it as an Ion decimal;
			// ExtendDB suite, measured on Amazon DynamoDB).
			if _, err := number.Parse(src[i : i+n]); err != nil && err.Error() == number.MsgNotANumber {
				return nil, &lexError{"number out of range"}
			}
			emit(tNumber, src[i:i+n], n)
		case c == '?':
			emit(tParam, "?", 1)
		default:
			p := punct(src[i:])
			if p == "" {
				return nil, &lexError{fmt.Sprintf("unexpected character %q", c)}
			}
			emit(tPunct, p, len(p))
		}
	}
	out = append(out, token{kind: tEOF, pos: Pos{Line: line, Col: col}, off: len(src)})
	return out, nil
}

// IsJavaSpace reports whether r is whitespace for Java's
// Character.isWhitespace: the ASCII controls \t to \r and \x1c to \x1f,
// space, and the Unicode space, line and paragraph separators except the
// no-break spaces.
func IsJavaSpace(r rune) bool {
	switch {
	case r == ' ' || (r >= '\t' && r <= '\r') || (r >= 0x1c && r <= 0x1f):
		return true
	case r == 0xa0 || r == 0x2007 || r == 0x202f:
		return false
	case r == 0x2028 || r == 0x2029:
		return true
	}
	return r > 0x7f && unicode.Is(unicode.Zs, r)
}

func isWordStart(c byte) bool {
	return c == '_' || c == '$' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isWordPart(c byte) bool { return isWordStart(c) || isDigit(c) }

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// quoted reads a quoted token starting at s[0] == q; a doubled quote stands
// for one quote. It returns the content, the bytes consumed and whether the
// quote is closed.
func quoted(s string, q byte) (string, int, bool) {
	var b strings.Builder
	for j := 1; j < len(s); j++ {
		if s[j] == q {
			if q != '`' && j+1 < len(s) && s[j+1] == q {
				b.WriteByte(q)
				j++
				continue
			}
			return b.String(), j + 1, true
		}
		b.WriteByte(s[j])
	}
	return "", 0, false
}

// lexNumber reads digits, an optional dot and digits, an optional exponent
// with digits. A second dot right after the number's dot, or an exponent
// without digits, does not lex.
func lexNumber(s string) (int, bool) {
	j := 0
	for j < len(s) && isDigit(s[j]) {
		j++
	}
	if j < len(s) && s[j] == '.' {
		j++
		if j < len(s) && s[j] == '.' {
			return 0, false
		}
		for j < len(s) && isDigit(s[j]) {
			j++
		}
	}
	if j < len(s) && (s[j] == 'e' || s[j] == 'E') {
		k := j + 1
		if k < len(s) && (s[k] == '+' || s[k] == '-') {
			k++
		}
		d := k
		for k < len(s) && isDigit(s[k]) {
			k++
		}
		if k == d {
			return 0, false
		}
		j = k
	}
	return j, true
}

var puncts = []string{"<<", ">>", "<=", ">=", "<>", "!=", "||", "(", ")", "[", "]", "{", "}", ",", ".", ":", "*", "+", "-", "/", "%", "=", "<", ">", ";"}

func punct(s string) string {
	for _, p := range puncts {
		if strings.HasPrefix(s, p) {
			return p
		}
	}
	return ""
}

// Word classes of the service's lexer (partiql-lang-kotlin).
const (
	wordName = iota
	wordKeyword
	wordOperator // and, or, not, is, in, like, between, union, except, intersect
	wordLiteral  // true, false, null, missing
	wordSpecial  // as, at, by, asc, desc, for, nulls, first, last
)

func wordClass(w string) int {
	l := strings.ToLower(w)
	switch l {
	case "and", "or", "not", "is", "in", "like", "between", "union", "except", "intersect":
		return wordOperator
	case "as", "at", "by", "asc", "desc", "for", "nulls", "first", "last":
		return wordSpecial
	case "true", "false", "null", "missing":
		return wordLiteral
	}
	if i := sort.SearchStrings(keywords, l); i < len(keywords) && keywords[i] == l {
		return wordKeyword
	}
	return wordName
}

// functionKeywords are keywords that start a call when "(" follows.
var functionKeywords = map[string]bool{
	"exists": true, "count": true, "avg": true, "max": true, "min": true, "sum": true, "substring": true,
	"char_length": true, "character_length": true, "octet_length": true, "bit_length": true, "upper": true,
	"lower": true, "size": true, "sexp": true, "list": true, "bag": true, "cast": true, "can_cast": true,
	"can_lossless_cast": true, "nullif": true, "coalesce": true, "trim": true, "extract": true,
	"date_add": true, "date_diff": true,
}

// keywords are the reserved words of the PartiQL grammar (sorted).
var keywords = []string{
	"absolute", "action", "add", "all", "allocate", "alter", "any", "are", "assertion", "authorization", "avg",
	"bag", "begin", "bigint", "bit", "bit_length", "blob", "bool", "boolean", "can_cast", "can_lossless_cast",
	"cascade", "cascaded", "case", "cast", "catalog", "char", "char_length", "character", "character_length",
	"check", "clob", "close", "coalesce", "collate", "collation", "column", "commit", "conflict", "connect",
	"connection", "constraint", "constraints", "continue", "convert", "corresponding", "count", "create",
	"cross", "current", "current_date", "current_time", "current_timestamp", "current_user", "cursor", "date",
	"date_add", "date_diff", "deallocate", "dec", "decimal", "declare", "default", "deferrable", "deferred",
	"delete", "describe", "descriptor", "diagnostics", "disconnect", "distinct", "do", "domain", "double",
	"drop", "else", "end", "escape", "exception", "exec", "execute", "exists", "external", "extract", "fetch",
	"float", "foreign", "found", "from", "full", "get", "global", "go", "goto", "grant", "group", "having",
	"identity", "immediate", "index", "indicator", "initially", "inner", "input", "insensitive", "insert", "int",
	"int2", "int4", "int8", "integer", "integer2", "integer4", "integer8", "interval", "into", "isolation", "join",
	"key", "language", "left", "let", "level", "limit", "list", "local", "lower", "match", "max", "min",
	"modified", "module", "names", "national", "natural", "nchar", "new", "next", "no", "nothing", "nullif",
	"numeric", "octet_length", "of", "offset", "old", "on", "only", "open", "option", "order", "outer", "output",
	"overlaps", "pad", "partial", "pivot", "position", "precision", "prepare", "preserve", "primary", "prior",
	"privileges", "procedure", "public", "read", "real", "references", "relative", "remove", "restrict",
	"returning", "revoke", "right", "rollback", "rows", "schema", "scroll", "section", "select", "session",
	"session_user", "set", "sexp", "size", "smallint", "some", "space", "sql", "sqlcode", "sqlerror", "sqlstate",
	"string", "struct", "substring", "sum", "symbol", "system_user", "table", "temporary", "then", "time",
	"timestamp", "to", "transaction", "translate", "translation", "trim", "tuple", "unique", "unknown",
	"unpivot", "update", "upper", "usage", "user", "using", "value", "values", "varchar", "varying", "view",
	"when", "whenever", "where", "with", "work", "write", "zone",
}
