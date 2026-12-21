// Benchmarks for the hot paths: Parse, Canonical, AppendOrdered, DecodeOrdered, Add.

package number

import "testing"

var benchInputs = []string{"42", "-3.14159", "12345678901234567890123456789012345678", "1.5e-100", "0.000012"}

func BenchmarkParse(b *testing.B) {
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if _, err := Parse(benchInputs[i%len(benchInputs)]); err != nil {
			b.Fatal(err)
		}
	}
}

func benchDecimals() []Decimal {
	ds := make([]Decimal, len(benchInputs))
	for i, s := range benchInputs {
		ds[i] = MustParse(s)
	}
	return ds
}

func BenchmarkCanonical(b *testing.B) {
	ds := benchDecimals()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		_ = ds[i%len(ds)].Canonical()
	}
}

func BenchmarkAppendOrdered(b *testing.B) {
	ds := benchDecimals()
	buf := make([]byte, 0, MaxOrderedLen)
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		buf = ds[i%len(ds)].AppendOrdered(buf[:0])
	}
}

func BenchmarkDecodeOrdered(b *testing.B) {
	ds := benchDecimals()
	encs := make([][]byte, len(ds))
	for i, d := range ds {
		encs[i] = d.AppendOrdered(nil)
	}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if _, _, err := DecodeOrdered(encs[i%len(encs)]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAdd(b *testing.B) {
	x, y := MustParse("12345.678"), MustParse("-0.0009")
	b.ReportAllocs()
	for b.Loop() {
		if _, err := x.Add(y); err != nil {
			b.Fatal(err)
		}
	}
}
