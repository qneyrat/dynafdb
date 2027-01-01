package catalog

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Tag limits, in UTF-16 code units for the lengths.
const (
	MaxTags        = 50
	MaxTagKeyLen   = 128
	MaxTagValueLen = 256
)

// MsgTooManyTags refuses more than MaxTags tags (wording not verified).
const MsgTooManyTags = invalidParam + "The number of tags exceeds the limit of 50 for the resource"

// tagText reports whether s holds only what the service accepts in a tag:
// the letters, numbers and separators of Unicode 13.0 and _ . : / = + - @.
func tagText(s string) bool {
	for i, r := range s {
		switch {
		case r == unicode.ReplacementChar && !strings.HasPrefix(s[i:], string(r)): // invalid UTF-8
			return false
		case r < 0x80:
			if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune(" _.:/=+-@", r)) {
				return false
			}
		case !unicode.In(r, unicode.L, unicode.N, unicode.Z) || unicode.Is(afterUnicode13, r):
			return false
		}
	}
	return true
}

func checkTagKey(k string) error {
	if n := utf16Len(k); n < 1 || n > MaxTagKeyLen || !tagText(k) {
		return validation("The Tag Key provided is invalid, Key: " + k)
	}
	if len(k) >= 4 && strings.EqualFold(k[:4], "aws:") {
		return validation("Tag Key cannot be prefixed with aws:, Key: " + k)
	}
	return nil
}

// checkTags checks tags in the order of the request, each one's key before
// its value.
func checkTags(tags []api.Tag) error {
	var c protocol.Constraints
	for i, t := range tags {
		if t.Key == nil {
			c.Null(fmt.Sprintf("tags.%d.member.key", i+1))
		}
		if t.Value == nil {
			c.Null(fmt.Sprintf("tags.%d.member.value", i+1))
		}
	}
	if err := c.Err(); err != nil {
		return err
	}
	for _, t := range tags {
		if err := checkTagKey(*t.Key); err != nil {
			return err
		}
		if utf16Len(*t.Value) > MaxTagValueLen || !tagText(*t.Value) {
			return validation("The Tag Value provided is invalid, Value: " + *t.Value)
		}
	}
	return nil
}

// checkReservedTags refuses a key that reads "aws:" once letter case is
// folded in full (U+017F is an s). The service answers it much later than
// the plain prefix, and without a detail.
func checkReservedTags(tags []api.Tag) error {
	for _, t := range tags {
		if r := []rune(*t.Key); len(r) >= 4 && strings.EqualFold(string(r[:4]), "aws:") {
			return validation("One or more parameter values were invalid")
		}
	}
	return nil
}

func tagsOf(in []api.Tag) []Tag {
	if in == nil {
		return nil
	}
	out := make([]Tag, 0, len(in))
	for _, t := range in {
		out = append(out, Tag{Key: *t.Key, Value: *t.Value})
	}
	return out
}

// afterUnicode13 lists the letters, numbers and separators that the tables of
// package unicode have and Unicode 13.0 had not (TestTagUnicode counts what
// is left: extend the list when Go moves to a later Unicode).
var afterUnicode13 = &unicode.RangeTable{
	R16: []unicode.Range16{
		{0x870, 0x887, 1}, {0x889, 0x88e, 1}, {0x8b5, 0x8b5, 1}, {0x8c8, 0x8c9, 1}, {0xc5d, 0xc5d, 1},
		{0xcdd, 0xcdd, 1}, {0x170d, 0x170d, 1}, {0x171f, 0x171f, 1}, {0x1b4c, 0x1b4c, 1},
		{0x2c2f, 0x2c2f, 1}, {0x2c5f, 0x2c5f, 1}, {0x9ffd, 0x9fff, 1}, {0xa7c0, 0xa7c1, 1},
		{0xa7d0, 0xa7d1, 1}, {0xa7d3, 0xa7d3, 1}, {0xa7d5, 0xa7d9, 1}, {0xa7f2, 0xa7f4, 1},
	},
	R32: []unicode.Range32{
		{0x10570, 0x1057a, 1}, {0x1057c, 0x1058a, 1}, {0x1058c, 0x10592, 1}, {0x10594, 0x10595, 1},
		{0x10597, 0x105a1, 1}, {0x105a3, 0x105b1, 1}, {0x105b3, 0x105b9, 1}, {0x105bb, 0x105bc, 1},
		{0x10780, 0x10785, 1}, {0x10787, 0x107b0, 1}, {0x107b2, 0x107ba, 1}, {0x10f70, 0x10f81, 1},
		{0x11071, 0x11072, 1}, {0x11075, 0x11075, 1}, {0x1123f, 0x11240, 1}, {0x11740, 0x11746, 1},
		{0x11ab0, 0x11abf, 1}, {0x11f02, 0x11f02, 1}, {0x11f04, 0x11f10, 1}, {0x11f12, 0x11f33, 1},
		{0x11f50, 0x11f59, 1}, {0x12f90, 0x12ff0, 1}, {0x1342f, 0x1342f, 1}, {0x13441, 0x13446, 1},
		{0x16a70, 0x16abe, 1}, {0x16ac0, 0x16ac9, 1}, {0x1aff0, 0x1aff3, 1}, {0x1aff5, 0x1affb, 1},
		{0x1affd, 0x1affe, 1}, {0x1b11f, 0x1b122, 1}, {0x1b132, 0x1b132, 1}, {0x1b155, 0x1b155, 1},
		{0x1d2c0, 0x1d2d3, 1}, {0x1df00, 0x1df1e, 1}, {0x1df25, 0x1df2a, 1}, {0x1e030, 0x1e06d, 1},
		{0x1e290, 0x1e2ad, 1}, {0x1e4d0, 0x1e4eb, 1}, {0x1e4f0, 0x1e4f9, 1}, {0x1e7e0, 0x1e7e6, 1},
		{0x1e7e8, 0x1e7eb, 1}, {0x1e7ed, 0x1e7ee, 1}, {0x1e7f0, 0x1e7fe, 1}, {0x2a6de, 0x2a6df, 1},
		{0x2b735, 0x2b739, 1}, {0x31350, 0x323af, 1},
	},
}
