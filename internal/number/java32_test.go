package number

import "testing"

func TestMagnitude32(t *testing.T) {
	for _, c := range []struct {
		in   string
		mag  int64
		fits bool
	}{
		{"1", 1, true}, {"0", 1, true}, {"-12.50", 2, true}, {"0.001", -2, true}, {"+3e2", 3, true},
		{"1e2147483646", 1<<31 - 1, true}, {"1e2147483647", 1 << 31, true}, {"1e2147483648", 0, false},
		{"1e-2147483647", 1 - (1<<31 - 1), true}, {"1.5e-2147483647", 0, false}, {"1e99999999999", 0, false},
	} {
		if mag, fits := Magnitude32(c.in); mag != c.mag || fits != c.fits {
			t.Errorf("Magnitude32(%q) = %d, %v, want %d, %v", c.in, mag, fits, c.mag, c.fits)
		}
	}
}

func TestParseParameter(t *testing.T) {
	for in, want := range map[string]string{
		"1.50": "", "1e125": "", "0": "",
		"1e126": MsgOverflow, "1e2147483646": MsgOverflow, "1e2147483647": MsgUnderflow, "1e-131": MsgUnderflow,
		"":              MsgNotANumber,
		"abc":           MsgNotANumber + ": abc",
		"1e2147483648":  MsgNotANumber + ": 1e2147483648",
		"1e-2147483648": MsgNotANumber + ": 1e-2147483648",
	} {
		_, err := ParseParameter(in)
		if err == nil && want != "" || err != nil && err.Error() != want {
			t.Errorf("ParseParameter(%q) = %v, want %q", in, err, want)
		}
	}
}
