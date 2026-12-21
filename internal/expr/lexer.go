// Package expr: lexer shared by every expression grammar.
//
// The token set mirrors the one DynamoDB uses (observed on DynamoDB Local):
//   - identifiers start with an ASCII letter, then letters, digits and '_';
//   - SET, REMOVE, ADD, DELETE, AND, OR, NOT, BETWEEN and IN are keywords in any case;
//   - #name and :value placeholders take one or more of [A-Za-z0-9_];
//   - list indexes are "0" or a digit string without a leading zero ("01" is "0", "1");
//   - any other character is a one-character error token that no rule accepts, so it
//     surfaces as a syntax error naming that character. Characters outside the Basic
//     Multilingual Plane count as two such tokens, like Java's UTF-16 strings.

package expr

import (
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

type tokKind uint8

const (
	tEOF tokKind = iota
	tIdent
	tName  // #name
	tValue // :value
	tIndex // unsigned integer literal
	tAnd
	tOr
	tNot
	tBetween
	tIn
	tSet
	tRemove
	tAdd
	tDelete
	tEq
	tNe
	tLt
	tLe
	tGt
	tGe
	tLParen
	tRParen
	tLBrack
	tRBrack
	tComma
	tDot
	tPlus
	tMinus
	tInvalid
)

// token is one lexeme. start and end are byte offsets into the source; the EOF token
// sits at len(src).
type token struct {
	kind       tokKind
	text       string
	start, end int
}

var keywords = map[string]tokKind{
	"AND": tAnd, "OR": tOr, "NOT": tNot, "BETWEEN": tBetween, "IN": tIn,
	"SET": tSet, "REMOVE": tRemove, "ADD": tAdd, "DELETE": tDelete,
}

func isLetter(c byte) bool { return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' }
func isDigit(c byte) bool  { return c >= '0' && c <= '9' }
func isWord(c byte) bool   { return isLetter(c) || isDigit(c) || c == '_' }

// lex splits src into tokens, always ending with an EOF token.
func lex(src string) []token {
	var toks []token
	i := 0
	emit := func(k tokKind, start, end int) {
		toks = append(toks, token{kind: k, text: src[start:end], start: start, end: end})
	}
	for i < len(src) {
		c := src[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case isLetter(c):
			j := i + 1
			for j < len(src) && isWord(src[j]) {
				j++
			}
			k := tIdent
			if kw, ok := keywords[strings.ToUpper(src[i:j])]; ok {
				k = kw
			}
			emit(k, i, j)
			i = j
		case c == '#' || c == ':':
			j := i + 1
			for j < len(src) && isWord(src[j]) {
				j++
			}
			if j == i+1 {
				emit(tInvalid, i, j)
			} else if c == '#' {
				emit(tName, i, j)
			} else {
				emit(tValue, i, j)
			}
			i = j
		case isDigit(c):
			j := i + 1
			if c != '0' {
				for j < len(src) && isDigit(src[j]) {
					j++
				}
			}
			emit(tIndex, i, j)
			i = j
		case c == '<':
			switch {
			case i+1 < len(src) && src[i+1] == '=':
				emit(tLe, i, i+2)
				i += 2
			case i+1 < len(src) && src[i+1] == '>':
				emit(tNe, i, i+2)
				i += 2
			default:
				emit(tLt, i, i+1)
				i++
			}
		case c == '>':
			if i+1 < len(src) && src[i+1] == '=' {
				emit(tGe, i, i+2)
				i += 2
			} else {
				emit(tGt, i, i+1)
				i++
			}
		case strings.IndexByte("=()[],.+-", c) >= 0:
			emit(punct[c], i, i+1)
			i++
		default:
			r, n := utf8.DecodeRuneInString(src[i:])
			if r >= 0x10000 {
				// Java sees two UTF-16 code units, hence two error tokens. A lone
				// surrogate cannot be written in UTF-8: its text is U+FFFD.
				hi, lo := utf16.EncodeRune(r)
				toks = append(toks,
					token{kind: tInvalid, text: string(hi), start: i, end: i + n},
					token{kind: tInvalid, text: string(lo), start: i, end: i + n})
			} else {
				emit(tInvalid, i, i+n)
			}
			i += n
		}
	}
	toks = append(toks, token{kind: tEOF, text: "<EOF>", start: len(src), end: len(src)})
	return toks
}

var punct = map[byte]tokKind{
	'=': tEq, '(': tLParen, ')': tRParen, '[': tLBrack, ']': tRBrack,
	',': tComma, '.': tDot, '+': tPlus, '-': tMinus,
}

// utf16Len is the length of s in UTF-16 code units, the unit of DynamoDB's
// expression size limit.
func utf16Len(s string) int {
	n := 0
	for _, r := range s {
		if r >= 0x10000 {
			n += 2
		} else {
			n++
		}
	}
	return n
}

// syntaxError builds DynamoDB's syntax error for the token at index i: the token text,
// and the source from the start of the previous token (or of the input) to the end of
// the next token (or of the input).
func syntaxError(src string, toks []token, i int) string {
	start := 0
	if i > 0 {
		start = toks[i-1].start
	}
	end := len(src)
	if toks[i].kind != tEOF && i+1 < len(toks) && toks[i+1].kind != tEOF {
		end = toks[i+1].end
	}
	return "Syntax error; token: \"" + toks[i].text + "\", near: \"" + src[start:end] + "\""
}
