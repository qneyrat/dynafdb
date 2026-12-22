package export

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"

	"github.com/qneyrat/dynafdb/internal/types"
)

func sampleItem() types.Item {
	return types.Item{
		"pk":   types.S("a\"b\\c\né"),
		"n":    types.N("600"),
		"f":    types.N("-1.5"),
		"z":    types.N("0"),
		"bin":  types.B([]byte{0, 1, 2, 255}),
		"ss":   types.SS("x", "y"),
		"ns":   types.NS("1", "2.5"),
		"bs":   types.BS([]byte("a"), []byte("b")),
		"ok":   types.Bool(true),
		"nul":  types.Null(),
		"list": types.L(types.S("s"), types.N("3"), types.L(types.Bool(false))),
		"map":  types.M(map[string]types.AV{"in": types.M(map[string]types.AV{"deep": types.N("12345678901234567890")}), "weird name": types.S("v")}),
		"$x":   types.S("dollar"),
		"null": types.S("keyword field"),
	}
}

func TestIonDecimal(t *testing.T) {
	for in, want := range map[string]string{"103": "103.", "600": "6d2", "2000": "2d3", "0": "0.", "-600": "-6d2", "1.5": "1.5", "-0.001": "-0.001", "10": "1d1"} {
		if got := ionDecimal(in); got != want {
			t.Errorf("ionDecimal(%s) = %s, want %s", in, got, want)
		}
	}
}

func TestIonRoundTrip(t *testing.T) {
	it := sampleItem()
	line, err := appendItemLine(nil, formatION, it)
	if err != nil {
		t.Fatal(err)
	}
	r := newIonReader(bytes.NewReader(line))
	got, err := r.Next()
	if err != nil {
		t.Fatalf("%v in %s", err, line)
	}
	if !reflect.DeepEqual(got, it) {
		t.Fatalf("round trip:\n got %v\nwant %v\nline %s", got, it, line)
	}
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("second Next = %v", err)
	}
}

// The sample of the import documentation (developerguide
// S3DataImport.Format.html): a version marker then a list of structs.
func TestIonDocumentedSample(t *testing.T) {
	src := `$ion_1_0
[
  {
    Item:{
      Authors:$dynamodb_SS::["Author1","Author2"],
      Dimensions:"8.5 x 11.0 x 1.5",
      ISBN:"333-3333333333",
      Id:103.,
      InPublication:false,
      PageCount:6d2,
      Price:2d3,
      ProductCategory:"Book",
      Title:"Book 103 Title"
    }
  },
  // a comment
  { Item:{ ISBN:'''444-''' '''4444444444''', Id:0x68, Blob:{{YWJj}}, Clob:{{"abc"}}, F:1.5e2, N:null.string, L:(1 2) } }
]
$ion_1_0 {Item:{ISBN:"555"}}`
	r := newIonReader(strings.NewReader(src))
	var got []types.Item
	for {
		it, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, it)
	}
	if len(got) != 3 {
		t.Fatalf("got %d items", len(got))
	}
	first := got[0]
	if first["Id"].N != "103" || first["PageCount"].N != "600" || first["Price"].N != "2000" || first["Authors"].Kind != types.KindSS || first["InPublication"].BOOL {
		t.Fatalf("first = %v", first)
	}
	second := got[1]
	if second["ISBN"].S != "444-4444444444" || second["Id"].N != "104" || string(second["Blob"].B) != "abc" || string(second["Clob"].B) != "abc" ||
		second["F"].N != "150" || second["N"].Kind != types.KindNULL || len(second["L"].L) != 2 {
		t.Fatalf("second = %v", second)
	}
}

func TestJSONReaderRows(t *testing.T) {
	src := `{"Item":{"pk":{"S":"A1"}}}

{"Item":{"pk":{"S":"A2"},"n":{"N":"1E126"}}}
{"Item":{"pk":{"S":"A3"},"b":{"B":"YQ"}}}
{"Item":{"pk":{"S":"A4"}}}
`
	r := newJSONReader(strings.NewReader(src))
	it, err := r.Next()
	if err != nil || it["pk"].S != "A1" {
		t.Fatalf("first = %v %v", it, err)
	}
	_, err = r.Next()
	var re *rowError
	if !errors.As(err, &re) || re.fatal {
		t.Fatalf("out of range number = %v, want a skipped row", err)
	}
	_, err = r.Next()
	if !errors.As(err, &re) || !re.fatal {
		t.Fatalf("unpadded base64 = %v, want a row ending the file", err)
	}
	for _, line := range []string{`{"pk":{"S":"x"}}`, `{"Item": {"pk"`, `{"Item":{"n":{"N":"abc"}}}`} {
		_, err := newJSONReader(strings.NewReader(line + "\n")).Next()
		if !errors.As(err, &re) || !re.fatal {
			t.Errorf("%s: %v, want a row ending the file", line, err)
		}
	}
}

func TestCSVReader(t *testing.T) {
	src := "a;1;x\n\"b;c\";2;\n\n\"q\"\"uote\";1E126;z\nonly\n"
	r := newCSVReader(strings.NewReader(src), ';', []string{"pk", "num", "other"}, map[string]types.Kind{"pk": types.KindS, "num": types.KindN})
	it, err := r.Next()
	if err != nil || !reflect.DeepEqual(it, types.Item{"pk": types.S("a"), "num": types.N("1"), "other": types.S("x")}) {
		t.Fatalf("row 1 = %v %v", it, err)
	}
	it, err = r.Next()
	if err != nil || !reflect.DeepEqual(it, types.Item{"pk": types.S("b;c"), "num": types.N("2")}) {
		t.Fatalf("row 2 = %v %v", it, err)
	}
	var re *rowError
	if _, err = r.Next(); !errors.As(err, &re) || re.fatal {
		t.Fatalf("row 3 = %v, want a skipped row", err)
	}
	if _, err = r.Next(); !errors.As(err, &re) || re.fatal {
		t.Fatalf("row 4 = %v, want a skipped row (column count)", err)
	}
	if _, err = r.Next(); err != io.EOF {
		t.Fatalf("end = %v", err)
	}
	// Header line.
	r = newCSVReader(strings.NewReader("pk,v\nk,1\n"), ',', nil, map[string]types.Kind{"pk": types.KindS})
	if it, err = r.Next(); err != nil || !reflect.DeepEqual(it, types.Item{"pk": types.S("k"), "v": types.S("1")}) {
		t.Fatalf("header row = %v %v", it, err)
	}
}

func TestDecompress(t *testing.T) {
	data := []byte(`{"Item":{"pk":{"S":"z"}}}` + "\n")
	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	_, _ = w.Write(data)
	_ = w.Close()
	enc, _ := zstd.NewWriter(nil)
	zs := enc.EncodeAll(data, nil)
	for name, c := range map[string][]byte{compressionGZIP: gz.Bytes(), compressionZSTD: zs, compressionNone: data} {
		r, closer, err := decompress(bytes.NewReader(c), name)
		if err != nil {
			t.Fatal(name, err)
		}
		it, err := newJSONReader(r).Next()
		closer()
		if err != nil || it["pk"].S != "z" {
			t.Fatalf("%s: %v %v", name, it, err)
		}
	}
}

func TestChangeLine(t *testing.T) {
	k := types.Item{"PK": types.S("CUST#200")}
	old := types.Item{"PK": types.S("CUST#200"), "LastName": types.S("Grace")}
	nw := types.Item{"PK": types.S("CUST#200"), "LastName": types.S("Smith")}
	b, err := appendChangeLine(nil, formatJSON, k, old, nw, 1680109764000000)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"Metadata":{"WriteTimestampMicros":{"N":"1680109764000000"}},"Keys":{"PK":{"S":"CUST#200"}},"OldImage":{"LastName":{"S":"Grace"},"PK":{"S":"CUST#200"}},"NewImage":{"LastName":{"S":"Smith"},"PK":{"S":"CUST#200"}}}` + "\n"
	if string(b) != want {
		t.Fatalf("got  %s\nwant %s", b, want)
	}
	b, _ = appendChangeLine(nil, formatION, k, nil, nw, 1684374845117899)
	if want := `$ion_1_0 {Record:{Keys:{PK:"CUST#200"},Metadata:{WriteTimestampMicros:1684374845117899.},NewImage:{LastName:"Smith",PK:"CUST#200"}}}` + "\n"; string(b) != want {
		t.Fatalf("ion got  %s\nwant %s", b, want)
	}
}

// Measured by ExtendDB on DynamoDB (tests/test_import_table_creation_parameters.py).
func TestPrefixPaths(t *testing.T) {
	for in, want := range map[string]string{
		"1 validation error detected: Value 'bad name' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+":                                                                                                                           "1 validation error detected: Value 'bad name' at 'tableCreationParameters.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
		"1 validation error detected: Value 'x' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+": "1 validation error detected: Value 'x' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3' at 'tableCreationParameters.globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
		"1 validation error detected: Value '[x]' at 'keySchema' failed to satisfy constraint: Member must have length less than or equal to 2":                                                                                                                                                "1 validation error detected: Value '[x]' at 'keySchema' failed to satisfy constraint: Member must have length less than or equal to 2",
		"TableName must be at least 3 characters long and at most 255 characters long":                                                                                                                                                                                                         "TableName must be at least 3 characters long and at most 255 characters long",
	} {
		if got := prefixPaths(in); got != want {
			t.Errorf("prefixPaths(%q)\n = %q\nwant %q", in, got, want)
		}
	}
}

func TestFileName(t *testing.T) {
	a, b := fileName("01695097218000-d6299cbd", 3, 0), fileName("01695097218000-d6299cbd", 3, 1)
	if len(a) != 26 || a == b || a != fileName("01695097218000-d6299cbd", 3, 0) {
		t.Fatalf("names %s %s", a, b)
	}
	if id := newID(1695097218000); len(id) != 23 || !strings.HasPrefix(id, "01695097218000-") {
		t.Fatalf("id %s", id)
	}
}
