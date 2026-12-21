// Tests of package api against its three references: the aws-sdk-go-v2 model
// (testdata/sdk_fields.json), the botocore model (testdata/roundtrip) and
// DynamoDB Local (testdata/oracle).

package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/number"
	"github.com/qneyrat/dynafdb/internal/types"
)

var (
	avType        = reflect.TypeFor[types.AV]()
	timestampType = reflect.TypeFor[Timestamp]()
	unmarshalerT  = reflect.TypeFor[json.Unmarshaler]()
	marshalerT    = reflect.TypeFor[json.Marshaler]()
)

// avJSONStarted reports whether types.AV has any JSON method yet (its encoding
// is written in package types). Before that, fixtures holding attribute values
// cannot round-trip and are skipped; as soon as one method exists they run, so
// a method on the wrong receiver fails instead of being skipped.
func avJSONStarted() bool {
	p := reflect.PointerTo(avType)
	return p.Implements(unmarshalerT) || p.Implements(marshalerT)
}

func skipWithoutAV(t *testing.T) {
	t.Helper()
	if !avJSONStarted() {
		t.Skip("types.AV has no JSON encoding yet (value-receiver MarshalJSON and pointer-receiver UnmarshalJSON expected)")
	}
}

// TestAVJSONReceivers checks the receivers the structs of this package need:
// MarshalJSON on the value (map values such as types.Item elements are not
// addressable, so a pointer-receiver MarshalJSON would be skipped silently)
// and UnmarshalJSON on the pointer.
func TestAVJSONReceivers(t *testing.T) {
	skipWithoutAV(t)
	if !avType.Implements(marshalerT) {
		t.Error("types.AV: MarshalJSON must have a value receiver")
	}
	if !reflect.PointerTo(avType).Implements(unmarshalerT) {
		t.Error("*types.AV must implement json.Unmarshaler")
	}
}

// reachesAV reports whether values of rt can contain a types.AV.
func reachesAV(rt reflect.Type, seen map[reflect.Type]bool) bool {
	if rt == avType {
		return true
	}
	if seen[rt] {
		return false
	}
	seen[rt] = true
	switch rt.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map:
		return reachesAV(rt.Elem(), seen)
	case reflect.Struct:
		for i := 0; i < rt.NumField(); i++ {
			if reachesAV(rt.Field(i).Type, seen) {
				return true
			}
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// Parity with the aws-sdk-go-v2 model.

type goldenField struct {
	Go       string `json:"go"`
	JSON     string `json:"json"`
	Type     string `json:"type"`
	Required bool   `json:"required"`
}

type golden struct {
	SDK        map[string]string `json:"sdk"`
	Operations map[string]struct {
		Input  string `json:"input"`
		Output string `json:"output"`
	} `json:"operations"`
	Shapes map[string]struct {
		Fields []goldenField `json:"fields"`
	} `json:"shapes"`
	Enums map[string][]string `json:"enums"`
}

func loadGolden(t *testing.T) *golden {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "sdk_fields.json"))
	if err != nil {
		t.Fatal(err)
	}
	var g golden
	if err := json.Unmarshal(b, &g); err != nil {
		t.Fatal(err)
	}
	return &g
}

func jsonName(sf reflect.StructField) (name string, opts string) {
	tag := sf.Tag.Get("json")
	name, opts, _ = strings.Cut(tag, ",")
	return name, opts
}

// defaulted lists the members kept as plain values: output-only members that
// the SDK models with a default and that DynamoDB always sends.
var defaulted = map[string]bool{
	"QueryOutput.Count": true, "QueryOutput.ScannedCount": true,
	"ScanOutput.Count": true, "ScanOutput.ScannedCount": true,
	"ImportTableDescription.ErrorCount": true, "ImportTableDescription.ImportedItemCount": true,
	"ImportTableDescription.ProcessedItemCount": true, "Endpoint.CachePeriodInMinutes": true,
}

type parity struct {
	t    *testing.T
	g    *golden
	seen map[string]bool
}

func (p *parity) shape(key string, rt reflect.Type, path string) {
	if p.seen[key+"|"+rt.Name()] {
		return
	}
	p.seen[key+"|"+rt.Name()] = true
	gs, ok := p.g.Shapes[key]
	if !ok {
		p.t.Errorf("%s: shape %s missing from golden", path, key)
		return
	}
	if rt.Kind() != reflect.Struct {
		p.t.Errorf("%s: %v is not a struct", path, rt)
		return
	}
	mine := map[string]reflect.StructField{}
	for i := 0; i < rt.NumField(); i++ {
		sf := rt.Field(i)
		name, opts := jsonName(sf)
		if name == "" || name == "-" {
			p.t.Errorf("%s.%s: no JSON name", rt.Name(), sf.Name)
			continue
		}
		mine[name] = sf
		// Presence policy (see doc.go).
		switch sf.Type.Kind() {
		case reflect.Pointer, reflect.Slice, reflect.Map:
			if opts != "omitzero" {
				p.t.Errorf("%s.%s: tag options %q, want omitzero", rt.Name(), sf.Name, opts)
			}
		default:
			if !defaulted[rt.Name()+"."+sf.Name] || opts != "" {
				p.t.Errorf("%s.%s: plain %v field with options %q", rt.Name(), sf.Name, sf.Type, opts)
			}
		}
	}
	for _, f := range gs.Fields {
		sf, ok := mine[f.JSON]
		if !ok {
			p.t.Errorf("%s (%s): missing JSON member %q (SDK field %s, %s)", path, rt.Name(), f.JSON, f.Go, f.Type)
			continue
		}
		delete(mine, f.JSON)
		if sf.Name != f.Go {
			p.t.Errorf("%s.%s: Go name differs from SDK %s", rt.Name(), sf.Name, f.Go)
		}
		p.typ(f.Type, sf.Type, path+"."+f.JSON)
	}
	for name, sf := range mine {
		p.t.Errorf("%s (%s): extra field %s (JSON %q) not in the SDK model", path, rt.Name(), sf.Name, name)
	}
}

func (p *parity) typ(desc string, rt reflect.Type, path string) {
	if rt.Kind() == reflect.Pointer {
		rt = rt.Elem()
	}
	fail := func() { p.t.Errorf("%s: Go type %v does not match SDK type %s", path, rt, desc) }
	switch {
	case desc == "av":
		if rt != avType {
			fail()
		}
	case desc == "timestamp":
		if rt != timestampType {
			fail()
		}
	case desc == "blob":
		if rt.Kind() != reflect.Slice || rt.Elem().Kind() != reflect.Uint8 {
			fail()
		}
	case desc == "float64":
		if rt != reflect.TypeFor[Double]() {
			fail()
		}
	case desc == "string" || desc == "bool" || desc == "int32" || desc == "int64":
		if rt.PkgPath() != "" || rt.Kind().String() != desc {
			fail()
		}
	case strings.HasPrefix(desc, "enum:"):
		want, ok := p.g.Enums[strings.TrimPrefix(desc, "enum:")]
		if rt.Kind() != reflect.String || rt.PkgPath() != timestampType.PkgPath() || !ok {
			fail()
			return
		}
		m := reflect.Zero(rt).MethodByName("Values")
		if !m.IsValid() {
			p.t.Errorf("%s: enum %v has no Values method", path, rt)
			return
		}
		vals := m.Call(nil)[0]
		var got []string
		for i := 0; i < vals.Len(); i++ {
			got = append(got, vals.Index(i).String())
		}
		w := slices.Clone(want)
		sort.Strings(got)
		sort.Strings(w)
		if !slices.Equal(got, w) {
			p.t.Errorf("%s: enum %v values %v, SDK has %v", path, rt, got, w)
		}
	case strings.HasPrefix(desc, "shape:"):
		p.shape(strings.TrimPrefix(desc, "shape:"), rt, path)
	case strings.HasPrefix(desc, "list<"):
		if rt.Kind() != reflect.Slice {
			fail()
			return
		}
		p.typ(desc[len("list<"):len(desc)-1], rt.Elem(), path+"[]")
	case strings.HasPrefix(desc, "map<"):
		if rt.Kind() != reflect.Map || rt.Key().Kind() != reflect.String {
			fail()
			return
		}
		p.typ(desc[len("map<"):len(desc)-1], rt.Elem(), path+"{}")
	default:
		p.t.Errorf("%s: unknown descriptor %q", path, desc)
	}
}

func TestSDKFieldParity(t *testing.T) {
	g := loadGolden(t)
	p := &parity{t: t, g: g, seen: map[string]bool{}}
	var targets []string
	for _, o := range Operations() {
		targets = append(targets, o.Target())
		gop, ok := g.Operations[o.Target()]
		if !ok {
			t.Errorf("%s: not in the SDK golden", o.Target())
			continue
		}
		in, out := reflect.TypeOf(o.NewInput()).Elem(), reflect.TypeOf(o.NewOutput()).Elem()
		if in.Name() != o.Name+"Input" || out.Name() != o.Name+"Output" {
			t.Errorf("%s: types %v/%v", o.Target(), in, out)
		}
		p.shape(gop.Input, in, o.Name+"Input")
		p.shape(gop.Output, out, o.Name+"Output")
	}
	for target := range g.Operations {
		if !slices.Contains(targets, target) {
			t.Errorf("%s: in the SDK golden, missing from Operations()", target)
		}
	}
	// Every golden shape must have been reached.
	reached := map[string]bool{}
	for k := range p.seen {
		reached[strings.Split(k, "|")[0]] = true
	}
	for k := range g.Shapes {
		if !reached[k] {
			t.Errorf("golden shape %s never compared", k)
		}
	}
	t.Logf("compared %d shapes, %d enums (SDK %v)", len(reached), len(g.Enums), g.SDK)
}

// ---------------------------------------------------------------------------
// Round trips.

// roundTrip decodes raw into v rejecting unknown members, encodes v again and
// checks that both JSON documents are equal (numbers compared as float64).
func roundTrip(t *testing.T, raw []byte, v any) {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		t.Fatalf("decode into %T: %v", v, err)
	}
	out, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encode %T: %v", v, err)
	}
	var want, got any
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	if d := jsonDiff("$", want, got); d != "" {
		t.Errorf("%T round trip differs: %s\nre-encoded: %s", v, d, out)
	}
	// Unmarshal (case-sensitive) must decode exact names to the same value.
	again := reflect.New(reflect.TypeOf(v).Elem()).Interface()
	if err := Unmarshal(raw, again); err != nil {
		t.Fatalf("Unmarshal into %T: %v", again, err)
	}
	if out2, err := json.Marshal(again); err != nil || !bytes.Equal(out, out2) {
		t.Errorf("Unmarshal and encoding/json disagree on %T: %s", v, out2)
	}
}

// jsonDiff returns the first difference between two decoded JSON values.
func jsonDiff(path string, a, b any) string {
	switch a := a.(type) {
	case map[string]any:
		bm, ok := b.(map[string]any)
		if !ok {
			return fmt.Sprintf("%s: want object, got %T", path, b)
		}
		keys := make([]string, 0, len(a)+len(bm))
		for k := range a {
			keys = append(keys, k)
		}
		for k := range bm {
			if _, ok := a[k]; !ok {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			av, aok := a[k]
			bv, bok := bm[k]
			switch {
			case !aok:
				return fmt.Sprintf("%s.%s: unexpected member", path, k)
			case !bok:
				return fmt.Sprintf("%s.%s: member lost", path, k)
			}
			if d := jsonDiff(path+"."+k, av, bv); d != "" {
				return d
			}
		}
		return ""
	case []any:
		bl, ok := b.([]any)
		if !ok || len(bl) != len(a) {
			return fmt.Sprintf("%s: want %v, got %v", path, a, b)
		}
		if strings.HasSuffix(path, ".NS") {
			// Number sets are written in numeric order (package types).
			a, bl = numericSorted(a), numericSorted(bl)
		}
		for i := range a {
			if d := jsonDiff(fmt.Sprintf("%s[%d]", path, i), a[i], bl[i]); d != "" {
				return d
			}
		}
		return ""
	default:
		if !reflect.DeepEqual(a, b) && !sameNumberString(path, a, b) {
			return fmt.Sprintf("%s: want %#v, got %#v", path, a, b)
		}
		return ""
	}
}

// numericSorted returns a copy of the number strings of l in numeric order.
func numericSorted(l []any) []any {
	out := slices.Clone(l)
	slices.SortStableFunc(out, func(x, y any) int {
		xs, _ := x.(string)
		ys, _ := y.(string)
		a, err1 := number.Parse(xs)
		b, err2 := number.Parse(ys)
		if err1 != nil || err2 != nil {
			return 0
		}
		return a.Cmp(b)
	})
	return out
}

// sameNumberString reports whether a and b are the same DynamoDB number
// written differently, at a path ending in an N member or an NS element:
// package types stores numbers in canonical form ("-1E+3" comes back as
// "-1000"), as DynamoDB does.
func sameNumberString(path string, a, b any) bool {
	as, ok1 := a.(string)
	bs, ok2 := b.(string)
	if !ok1 || !ok2 {
		return false
	}
	if !strings.HasSuffix(path, ".N") && !strings.Contains(path[strings.LastIndexByte(path, '.')+1:], "NS[") {
		return false
	}
	x, err1 := number.Parse(as)
	y, err2 := number.Parse(bs)
	return err1 == nil && err2 == nil && x.Equal(y) && bs == y.Canonical()
}

type roundTripFixture struct {
	Input       json.RawMessage `json:"input"`
	InputHasAV  bool            `json:"input_has_av"`
	Output      json.RawMessage `json:"output"`
	OutputHasAV bool            `json:"output_has_av"`
}

// TestRoundTripBotocore decodes, for every operation, a request and a response
// in which every member of the botocore model is set, and encodes them again.
func TestRoundTripBotocore(t *testing.T) {
	for _, o := range Operations() {
		t.Run(o.Target(), func(t *testing.T) {
			b, err := os.ReadFile(filepath.Join("testdata", "roundtrip", o.Target()+".json"))
			if err != nil {
				t.Fatalf("missing fixture: %v", err)
			}
			var fx roundTripFixture
			if err := json.Unmarshal(b, &fx); err != nil {
				t.Fatal(err)
			}
			t.Run("input", func(t *testing.T) {
				if fx.InputHasAV {
					skipWithoutAV(t)
				}
				roundTrip(t, fx.Input, o.NewInput())
			})
			t.Run("output", func(t *testing.T) {
				if fx.OutputHasAV {
					skipWithoutAV(t)
				}
				roundTrip(t, fx.Output, o.NewOutput())
			})
		})
	}
}

type oracleExchange struct {
	Target   string `json:"target"`
	Request  string `json:"request"`
	Response string `json:"response"`
}

// TestRoundTripOracle replays request and response bodies captured from
// DynamoDB Local.
func TestRoundTripOracle(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("testdata", "oracle", "*.json"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no oracle fixtures: %v", err)
	}
	for _, f := range files {
		t.Run(strings.TrimSuffix(filepath.Base(f), ".json"), func(t *testing.T) {
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			var ex oracleExchange
			if err := json.Unmarshal(b, &ex); err != nil {
				t.Fatal(err)
			}
			o, ok := LookupOperation(ex.Target)
			if !ok {
				t.Fatalf("unknown target %q", ex.Target)
			}
			t.Run("request", func(t *testing.T) {
				in := o.NewInput()
				if reachesAV(reflect.TypeOf(in), map[reflect.Type]bool{}) {
					skipWithoutAV(t)
				}
				roundTrip(t, []byte(ex.Request), in)
			})
			t.Run("response", func(t *testing.T) {
				out := o.NewOutput()
				if reachesAV(reflect.TypeOf(out), map[reflect.Type]bool{}) {
					skipWithoutAV(t)
				}
				roundTrip(t, []byte(ex.Response), out)
			})
		})
	}
}
