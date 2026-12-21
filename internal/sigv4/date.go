// Package sigv4: the lenient ISO 8601 date parser DynamoDB applies to
// X-Amz-Date and Date.
package sigv4

import "time"

// ParseDate parses a request date as DynamoDB does (behaviour mapped on the
// real endpoint, testdata/real_auth_errors_adv.json) and returns it in UTC.
//
// Accepted: a date YYYYMMDD or YYYY-MM-DD, optionally followed by 'T' and a
// time HH, HHMM or HHMMSS, each separator ':' optional, seconds optionally
// followed by '.' and a fraction. A zone ('Z', 'z', +HH:MM, +HHMM, -...) is
// allowed only after the seconds ("20261221T1043Z" is rejected); without it
// the time is UTC. Fields are range checked loosely (month 1-12, day 0-31,
// hour 0-24, minute 0-59, second 0-60) and then normalised like a lenient
// calendar: day 0 is the last day of the previous month, February 30 is in
// March, hour 24 is midnight of the next day.
func ParseDate(s string) (time.Time, bool) {
	p := 0
	digits := func(n int) (int, bool) {
		if p+n > len(s) {
			return 0, false
		}
		v := 0
		for _, c := range []byte(s[p : p+n]) {
			if c < '0' || c > '9' {
				return 0, false
			}
			v = v*10 + int(c-'0')
		}
		p += n
		return v, true
	}
	isDigit := func() bool { return p < len(s) && '0' <= s[p] && s[p] <= '9' }
	sep := func(c byte) bool {
		if p < len(s) && s[p] == c {
			p++
			return true
		}
		return false
	}

	year, ok := digits(4)
	if !ok {
		return time.Time{}, false
	}
	ext := sep('-')
	month, ok := digits(2)
	if !ok || (ext && !sep('-')) {
		return time.Time{}, false
	}
	day, ok := digits(2)
	if !ok {
		return time.Time{}, false
	}
	var hour, minute, sec, nsec, offset int
	if p < len(s) {
		if !sep('T') {
			return time.Time{}, false
		}
		if hour, ok = digits(2); !ok {
			return time.Time{}, false
		}
		hasSec := false
		if sep(':') || isDigit() {
			if minute, ok = digits(2); !ok {
				return time.Time{}, false
			}
			if sep(':') || isDigit() {
				if sec, ok = digits(2); !ok {
					return time.Time{}, false
				}
				hasSec = true
				if sep('.') {
					start, scale := p, 100000000
					for isDigit() {
						nsec += int(s[p]-'0') * scale
						scale /= 10
						p++
					}
					if p == start {
						return time.Time{}, false
					}
				}
			}
		}
		if p < len(s) {
			if !hasSec {
				return time.Time{}, false
			}
			switch s[p] {
			case 'Z', 'z':
				p++
			case '+', '-':
				sign := 1
				if s[p] == '-' {
					sign = -1
				}
				p++
				oh, ok1 := digits(2)
				sep(':')
				om, ok2 := digits(2)
				if !ok1 || !ok2 || oh > 23 || om > 59 {
					return time.Time{}, false
				}
				offset = sign * (oh*3600 + om*60)
			default:
				return time.Time{}, false
			}
		}
	}
	if p != len(s) || month < 1 || month > 12 || day > 31 || hour > 24 || minute > 59 || sec > 60 {
		return time.Time{}, false
	}
	t := time.Date(year, time.Month(month), day, hour, minute, sec, nsec, time.UTC)
	return t.Add(-time.Duration(offset) * time.Second), true
}
