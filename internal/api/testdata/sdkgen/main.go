// Command sdkgen reads the AWS SDK for Go v2 DynamoDB and DynamoDB Streams
// packages and produces, for package internal/api:
//
//   - with -gen DIR: the generated Go files (shapes, enums, operation registry);
//   - with -fields FILE: the golden list of every reachable shape, field, JSON
//     name and type that api's parity test compares the hand-maintained structs to.
//
// JSON member names are read from the SDK's schema-based serialization code
// (SerializeMembers and Deserialize methods naming schemas.<Shape>_<member>),
// not guessed from Go field names (DynamoDB Streams records use "eventID",
// "dynamodb", "userIdentity", ...); serialization and deserialization must
// agree. It lives in testdata with its own go.mod so that the SDK never becomes
// a dependency of dynafdb. To move to a newer SDK: go get the two modules here,
// rerun, then run fixtures.py and the api tests.
//
// Run from this directory:
//
//	go run . -gen ../.. -fields ../sdk_fields.json
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/doc"
	"go/format"
	"go/parser"
	"go/token"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"time"

	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	st "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	sttypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
)

const (
	pkgDDB = "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	pkgST  = "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"

	targetDDB = "DynamoDB_20120810"
	targetST  = "DynamoDBStreams_20120810"
)

type op struct {
	svc     string // "dynamodb" or "streams"
	name    string
	in, out reflect.Type
}

func t[T any]() reflect.Type { return reflect.TypeFor[T]() }

// ops is the list of operations package api models. SearchVectors and the bulk
// operations (StartBulkPutItems, DescribeBulkOperation, ListBulkOperations,
// CancelBulkOperation) are left out on purpose.
var ops = []op{
	{"dynamodb", "BatchExecuteStatement", t[ddb.BatchExecuteStatementInput](), t[ddb.BatchExecuteStatementOutput]()},
	{"dynamodb", "BatchGetItem", t[ddb.BatchGetItemInput](), t[ddb.BatchGetItemOutput]()},
	{"dynamodb", "BatchWriteItem", t[ddb.BatchWriteItemInput](), t[ddb.BatchWriteItemOutput]()},
	{"dynamodb", "CreateBackup", t[ddb.CreateBackupInput](), t[ddb.CreateBackupOutput]()},
	{"dynamodb", "CreateGlobalTable", t[ddb.CreateGlobalTableInput](), t[ddb.CreateGlobalTableOutput]()},
	{"dynamodb", "CreateTable", t[ddb.CreateTableInput](), t[ddb.CreateTableOutput]()},
	{"dynamodb", "DeleteBackup", t[ddb.DeleteBackupInput](), t[ddb.DeleteBackupOutput]()},
	{"dynamodb", "DeleteItem", t[ddb.DeleteItemInput](), t[ddb.DeleteItemOutput]()},
	{"dynamodb", "DeleteResourcePolicy", t[ddb.DeleteResourcePolicyInput](), t[ddb.DeleteResourcePolicyOutput]()},
	{"dynamodb", "DeleteTable", t[ddb.DeleteTableInput](), t[ddb.DeleteTableOutput]()},
	{"dynamodb", "DescribeBackup", t[ddb.DescribeBackupInput](), t[ddb.DescribeBackupOutput]()},
	{"dynamodb", "DescribeContinuousBackups", t[ddb.DescribeContinuousBackupsInput](), t[ddb.DescribeContinuousBackupsOutput]()},
	{"dynamodb", "DescribeContributorInsights", t[ddb.DescribeContributorInsightsInput](), t[ddb.DescribeContributorInsightsOutput]()},
	{"dynamodb", "DescribeEndpoints", t[ddb.DescribeEndpointsInput](), t[ddb.DescribeEndpointsOutput]()},
	{"dynamodb", "DescribeExport", t[ddb.DescribeExportInput](), t[ddb.DescribeExportOutput]()},
	{"dynamodb", "DescribeGlobalTable", t[ddb.DescribeGlobalTableInput](), t[ddb.DescribeGlobalTableOutput]()},
	{"dynamodb", "DescribeGlobalTableSettings", t[ddb.DescribeGlobalTableSettingsInput](), t[ddb.DescribeGlobalTableSettingsOutput]()},
	{"dynamodb", "DescribeImport", t[ddb.DescribeImportInput](), t[ddb.DescribeImportOutput]()},
	{"dynamodb", "DescribeKinesisStreamingDestination", t[ddb.DescribeKinesisStreamingDestinationInput](), t[ddb.DescribeKinesisStreamingDestinationOutput]()},
	{"dynamodb", "DescribeLimits", t[ddb.DescribeLimitsInput](), t[ddb.DescribeLimitsOutput]()},
	{"dynamodb", "DescribeTable", t[ddb.DescribeTableInput](), t[ddb.DescribeTableOutput]()},
	{"dynamodb", "DescribeTableReplicaAutoScaling", t[ddb.DescribeTableReplicaAutoScalingInput](), t[ddb.DescribeTableReplicaAutoScalingOutput]()},
	{"dynamodb", "DescribeTimeToLive", t[ddb.DescribeTimeToLiveInput](), t[ddb.DescribeTimeToLiveOutput]()},
	{"dynamodb", "DisableKinesisStreamingDestination", t[ddb.DisableKinesisStreamingDestinationInput](), t[ddb.DisableKinesisStreamingDestinationOutput]()},
	{"dynamodb", "EnableKinesisStreamingDestination", t[ddb.EnableKinesisStreamingDestinationInput](), t[ddb.EnableKinesisStreamingDestinationOutput]()},
	{"dynamodb", "ExecuteStatement", t[ddb.ExecuteStatementInput](), t[ddb.ExecuteStatementOutput]()},
	{"dynamodb", "ExecuteTransaction", t[ddb.ExecuteTransactionInput](), t[ddb.ExecuteTransactionOutput]()},
	{"dynamodb", "ExportTableToPointInTime", t[ddb.ExportTableToPointInTimeInput](), t[ddb.ExportTableToPointInTimeOutput]()},
	{"dynamodb", "GetItem", t[ddb.GetItemInput](), t[ddb.GetItemOutput]()},
	{"dynamodb", "GetResourcePolicy", t[ddb.GetResourcePolicyInput](), t[ddb.GetResourcePolicyOutput]()},
	{"dynamodb", "ImportTable", t[ddb.ImportTableInput](), t[ddb.ImportTableOutput]()},
	{"dynamodb", "ListBackups", t[ddb.ListBackupsInput](), t[ddb.ListBackupsOutput]()},
	{"dynamodb", "ListContributorInsights", t[ddb.ListContributorInsightsInput](), t[ddb.ListContributorInsightsOutput]()},
	{"dynamodb", "ListExports", t[ddb.ListExportsInput](), t[ddb.ListExportsOutput]()},
	{"dynamodb", "ListGlobalTables", t[ddb.ListGlobalTablesInput](), t[ddb.ListGlobalTablesOutput]()},
	{"dynamodb", "ListImports", t[ddb.ListImportsInput](), t[ddb.ListImportsOutput]()},
	{"dynamodb", "ListTables", t[ddb.ListTablesInput](), t[ddb.ListTablesOutput]()},
	{"dynamodb", "ListTagsOfResource", t[ddb.ListTagsOfResourceInput](), t[ddb.ListTagsOfResourceOutput]()},
	{"dynamodb", "PutItem", t[ddb.PutItemInput](), t[ddb.PutItemOutput]()},
	{"dynamodb", "PutResourcePolicy", t[ddb.PutResourcePolicyInput](), t[ddb.PutResourcePolicyOutput]()},
	{"dynamodb", "Query", t[ddb.QueryInput](), t[ddb.QueryOutput]()},
	{"dynamodb", "RestoreTableFromBackup", t[ddb.RestoreTableFromBackupInput](), t[ddb.RestoreTableFromBackupOutput]()},
	{"dynamodb", "RestoreTableToPointInTime", t[ddb.RestoreTableToPointInTimeInput](), t[ddb.RestoreTableToPointInTimeOutput]()},
	{"dynamodb", "Scan", t[ddb.ScanInput](), t[ddb.ScanOutput]()},
	{"dynamodb", "TagResource", t[ddb.TagResourceInput](), t[ddb.TagResourceOutput]()},
	{"dynamodb", "TransactGetItems", t[ddb.TransactGetItemsInput](), t[ddb.TransactGetItemsOutput]()},
	{"dynamodb", "TransactWriteItems", t[ddb.TransactWriteItemsInput](), t[ddb.TransactWriteItemsOutput]()},
	{"dynamodb", "UntagResource", t[ddb.UntagResourceInput](), t[ddb.UntagResourceOutput]()},
	{"dynamodb", "UpdateContinuousBackups", t[ddb.UpdateContinuousBackupsInput](), t[ddb.UpdateContinuousBackupsOutput]()},
	{"dynamodb", "UpdateContributorInsights", t[ddb.UpdateContributorInsightsInput](), t[ddb.UpdateContributorInsightsOutput]()},
	{"dynamodb", "UpdateGlobalTable", t[ddb.UpdateGlobalTableInput](), t[ddb.UpdateGlobalTableOutput]()},
	{"dynamodb", "UpdateGlobalTableSettings", t[ddb.UpdateGlobalTableSettingsInput](), t[ddb.UpdateGlobalTableSettingsOutput]()},
	{"dynamodb", "UpdateItem", t[ddb.UpdateItemInput](), t[ddb.UpdateItemOutput]()},
	{"dynamodb", "UpdateKinesisStreamingDestination", t[ddb.UpdateKinesisStreamingDestinationInput](), t[ddb.UpdateKinesisStreamingDestinationOutput]()},
	{"dynamodb", "UpdateTable", t[ddb.UpdateTableInput](), t[ddb.UpdateTableOutput]()},
	{"dynamodb", "UpdateTableReplicaAutoScaling", t[ddb.UpdateTableReplicaAutoScalingInput](), t[ddb.UpdateTableReplicaAutoScalingOutput]()},
	{"dynamodb", "UpdateTimeToLive", t[ddb.UpdateTimeToLiveInput](), t[ddb.UpdateTimeToLiveOutput]()},
	{"streams", "DescribeStream", t[st.DescribeStreamInput](), t[st.DescribeStreamOutput]()},
	{"streams", "GetRecords", t[st.GetRecordsInput](), t[st.GetRecordsOutput]()},
	{"streams", "GetShardIterator", t[st.GetShardIteratorInput](), t[st.GetShardIteratorOutput]()},
	{"streams", "ListStreams", t[st.ListStreamsInput](), t[st.ListStreamsOutput]()},
}

var (
	ddbAV = t[ddbtypes.AttributeValue]()
	stAV  = t[sttypes.AttributeValue]()
	tTime = t[time.Time]()
)

// svcOf returns "dynamodb" or "streams" for an SDK type.
func svcOf(rt reflect.Type) string {
	p := rt.PkgPath()
	switch {
	case strings.HasPrefix(p, pkgST):
		return "streams"
	case strings.HasPrefix(p, pkgDDB):
		return "dynamodb"
	}
	log.Fatalf("unexpected package %q for %v", p, rt)
	return ""
}

func key(rt reflect.Type) string { return svcOf(rt) + "." + rt.Name() }

// ---------------------------------------------------------------------------
// Source parsing: JSON names, docs, enum constant names.

type srcInfo struct {
	dir       string
	jsonNames map[string]map[string]string // Go type name -> Go field -> JSON name
	typeDocs  map[string]string            // Go type name -> doc
	fieldDocs map[string]map[string]string // Go type name -> field -> doc
	opDocs    map[string]string            // op name -> doc of the client method
	enumConst map[string]map[string]string // enum type -> value -> const name
}

func pkgDir(path string) string {
	out, err := exec.Command("go", "list", "-f", "{{.Dir}}", path).Output()
	if err != nil {
		log.Fatalf("go list %s: %v", path, err)
	}
	return strings.TrimSpace(string(out))
}

// The SDK uses schema-based serde: every struct has SerializeMembers and
// Deserialize methods that name a schema variable <Shape>_<member> per field,
// and <member> is the JSON member name (neither model has jsonName traits, which
// is checked below).
var (
	reFunc     = regexp.MustCompile(`^func \(v \*(\w+)\) (SerializeMembers|Deserialize)\(`)
	reSerField = regexp.MustCompile(`^\s*if .*\bv\.(\w+)`)
	reSchema   = regexp.MustCompile(`\bschemas\.([A-Za-z0-9]+)_(\w+)`)
	reDesCase  = regexp.MustCompile(`^\s*case schemas\.[A-Za-z0-9]+_(\w+):`)
	reDesField = regexp.MustCompile(`\bv\.(\w+)`)
	reEnum     = regexp.MustCompile(`^\t(\w+)\s+(\w+)\s+=\s+"([^"]*)"`)
)

func loadSrc(importPath string) *srcInfo {
	s := &srcInfo{
		dir:       pkgDir(importPath),
		jsonNames: map[string]map[string]string{},
		typeDocs:  map[string]string{},
		fieldDocs: map[string]map[string]string{},
		opDocs:    map[string]string{},
		enumConst: map[string]map[string]string{},
	}
	codecs, _ := filepath.Glob(filepath.Join(s.dir, "*.go"))
	more, _ := filepath.Glob(filepath.Join(s.dir, "types", "*.go"))
	for _, f := range append(codecs, more...) {
		if !strings.HasSuffix(f, "_test.go") {
			s.scanCodec(f)
		}
	}
	if b, err := os.ReadFile(filepath.Join(s.dir, "schemas", "schemas.go")); err != nil {
		log.Fatal(err)
	} else if bytes.Contains(bytes.ToLower(b), []byte("jsonname")) {
		log.Fatal("schemas.go has jsonName traits: member names are not the JSON names")
	}
	fset := token.NewFileSet()
	files, _ := filepath.Glob(filepath.Join(s.dir, "api_op_*.go"))
	files = append(files, filepath.Join(s.dir, "types", "types.go"), filepath.Join(s.dir, "types", "enums.go"))
	for _, f := range files {
		af, err := parser.ParseFile(fset, f, nil, parser.ParseComments)
		if err != nil {
			log.Fatal(err)
		}
		for _, d := range af.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Recv != nil && d.Doc != nil && strings.HasPrefix(filepath.Base(f), "api_op_") {
					s.opDocs[d.Name.Name] = d.Doc.Text()
				}
			case *ast.GenDecl:
				for _, sp := range d.Specs {
					ts, ok := sp.(*ast.TypeSpec)
					if !ok {
						continue
					}
					dc := ts.Doc
					if dc == nil {
						dc = d.Doc
					}
					if dc != nil {
						s.typeDocs[ts.Name.Name] = dc.Text()
					}
					stt, ok := ts.Type.(*ast.StructType)
					if !ok {
						continue
					}
					m := map[string]string{}
					for _, fl := range stt.Fields.List {
						for _, n := range fl.Names {
							if fl.Doc != nil {
								m[n.Name] = fl.Doc.Text()
							}
						}
					}
					s.fieldDocs[ts.Name.Name] = m
				}
			}
		}
	}
	ef, err := os.Open(filepath.Join(s.dir, "types", "enums.go"))
	if err != nil {
		log.Fatal(err)
	}
	defer ef.Close()
	sc := bufio.NewScanner(ef)
	for sc.Scan() {
		if m := reEnum.FindStringSubmatch(sc.Text()); m != nil {
			if s.enumConst[m[2]] == nil {
				s.enumConst[m[2]] = map[string]string{}
			}
			s.enumConst[m[2]][m[3]] = m[1]
		}
	}
	return s
}

func (s *srcInfo) set(typ, field, name string) {
	if s.jsonNames[typ] == nil {
		s.jsonNames[typ] = map[string]string{}
	}
	if old, ok := s.jsonNames[typ][field]; ok && old != name {
		log.Fatalf("%s.%s: JSON name %q vs %q", typ, field, old, name)
	}
	s.jsonNames[typ][field] = name
}

func (s *srcInfo) scanCodec(path string) {
	f, err := os.Open(path)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	var mode, typ, curField, curKey string
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "func ") {
			mode, typ, curField, curKey = "", "", "", ""
			if m := reFunc.FindStringSubmatch(line); m != nil {
				mode, typ = map[string]string{"SerializeMembers": "serialize", "Deserialize": "deserialize"}[m[2]], m[1]
			}
			continue
		}
		if typ == "" || typ == "AttributeValue" {
			continue
		}
		switch mode {
		case "serialize":
			if m := reSerField.FindStringSubmatch(line); m != nil {
				curField = m[1]
			}
			if m := reSchema.FindStringSubmatch(line); m != nil && curField != "" {
				s.set(typ, curField, m[2])
				curField = ""
			}
		case "deserialize":
			if m := reDesCase.FindStringSubmatch(line); m != nil {
				curKey = m[1]
				continue
			}
			if m := reDesField.FindStringSubmatch(line); m != nil && curKey != "" {
				s.set(typ, m[1], curKey)
				curKey = ""
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Model built by reflection.

type field struct {
	Go       string `json:"go"`
	JSON     string `json:"json"`
	Type     string `json:"type"`
	Required bool   `json:"required,omitempty"`

	rt  reflect.Type
	doc string
}

type shape struct {
	key    string // "dynamodb.X"
	svc    string
	sdk    string // SDK Go name
	name   string // Go name in package api
	rt     reflect.Type
	fields []field
	doc    string
	opName string // set for Input/Output shapes
	isIn   bool
}

type enum struct {
	key    string
	svc    string
	sdk    string
	name   string
	values []string
	consts map[string]string
	doc    string
}

type model struct {
	src    map[string]*srcInfo
	shapes map[string]*shape
	enums  map[string]*enum
	order  []string // shape keys in discovery order

	inputReach map[string]bool // shapes reachable from an operation input
}

func (m *model) markInput(rt reflect.Type) {
	switch rt.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map:
		m.markInput(rt.Elem())
		return
	case reflect.Struct:
		if rt == tTime {
			return
		}
		k := key(rt)
		if m.inputReach[k] {
			return
		}
		m.inputReach[k] = true
		for i := 0; i < rt.NumField(); i++ {
			if rt.Field(i).IsExported() {
				m.markInput(rt.Field(i).Type)
			}
		}
	}
}

func (m *model) visit(rt reflect.Type) {
	switch rt.Kind() {
	case reflect.Pointer, reflect.Slice:
		m.visit(rt.Elem())
		return
	case reflect.Map:
		m.visit(rt.Elem())
		return
	}
	if rt == ddbAV || rt == stAV || rt == tTime {
		return
	}
	switch rt.Kind() {
	case reflect.String:
		if rt.Name() != "string" && rt.PkgPath() != "" {
			k := key(rt)
			if m.enums[k] != nil {
				return
			}
			src := m.src[svcOf(rt)]
			vals := reflect.Zero(rt).MethodByName("Values").Call(nil)[0]
			e := &enum{key: k, svc: svcOf(rt), sdk: rt.Name(), consts: src.enumConst[rt.Name()], doc: src.typeDocs[rt.Name()]}
			for i := 0; i < vals.Len(); i++ {
				e.values = append(e.values, vals.Index(i).String())
			}
			m.enums[k] = e
		}
	case reflect.Struct:
		k := key(rt)
		if m.shapes[k] != nil {
			return
		}
		src := m.src[svcOf(rt)]
		sh := &shape{key: k, svc: svcOf(rt), sdk: rt.Name(), rt: rt, doc: src.typeDocs[rt.Name()]}
		m.shapes[k] = sh
		m.order = append(m.order, k)
		for i := 0; i < rt.NumField(); i++ {
			sf := rt.Field(i)
			if !sf.IsExported() || sf.Name == "ResultMetadata" {
				continue
			}
			jn, ok := src.jsonNames[rt.Name()][sf.Name]
			if !ok {
				log.Fatalf("%s.%s: no JSON name found in codecs", k, sf.Name)
			}
			fd := src.fieldDocs[rt.Name()][sf.Name]
			sh.fields = append(sh.fields, field{
				Go: sf.Name, JSON: jn, Type: desc(sf.Type), rt: sf.Type, doc: fd,
				Required: strings.Contains(fd, "This member is required."),
			})
			m.visit(sf.Type)
		}
	}
}

// desc is the language-neutral type descriptor stored in the golden file.
func desc(rt reflect.Type) string {
	if rt == ddbAV || rt == stAV {
		return "av"
	}
	if rt == tTime {
		return "timestamp"
	}
	switch rt.Kind() {
	case reflect.Pointer:
		return desc(rt.Elem())
	case reflect.Slice:
		if rt.Elem().Kind() == reflect.Uint8 {
			return "blob"
		}
		return "list<" + desc(rt.Elem()) + ">"
	case reflect.Map:
		return "map<" + desc(rt.Elem()) + ">"
	case reflect.Struct:
		return "shape:" + key(rt)
	case reflect.String:
		if rt.PkgPath() != "" {
			return "enum:" + key(rt)
		}
		return "string"
	case reflect.Bool, reflect.Int32, reflect.Int64, reflect.Float64:
		return rt.Kind().String()
	}
	log.Fatalf("unsupported type %v", rt)
	return ""
}

// ---------------------------------------------------------------------------
// Naming: Streams shapes reuse the DynamoDB Go type when identical, else get a
// "Streams" prefix.

func (m *model) sameShape(a, b *shape) bool {
	if len(a.fields) != len(b.fields) {
		return false
	}
	for i := range a.fields {
		fa, fb := a.fields[i], b.fields[i]
		if fa.Go != fb.Go || fa.JSON != fb.JSON || strings.ReplaceAll(fa.Type, "streams.", "dynamodb.") != fb.Type {
			return false
		}
	}
	return true
}

func sameEnum(a, b *enum) bool {
	x, y := append([]string(nil), a.values...), append([]string(nil), b.values...)
	sort.Strings(x)
	sort.Strings(y)
	return strings.Join(x, ",") == strings.Join(y, ",")
}

func (m *model) assignNames() {
	for _, sh := range m.shapes {
		sh.name = sh.sdk
	}
	for _, e := range m.enums {
		e.name = e.sdk
	}
	for _, sh := range m.shapes {
		if sh.svc != "streams" {
			continue
		}
		if d := m.shapes["dynamodb."+sh.sdk]; d != nil {
			if m.sameShape(sh, d) {
				sh.name = "" // reuse
			} else {
				sh.name = "Streams" + sh.sdk
			}
		}
	}
	for _, e := range m.enums {
		if e.svc != "streams" {
			continue
		}
		if d := m.enums["dynamodb."+e.sdk]; d != nil {
			if sameEnum(e, d) {
				e.name = ""
			} else {
				e.name = "Streams" + e.sdk
			}
		}
	}
}

func (m *model) goName(k string) string {
	if sh := m.shapes[k]; sh != nil {
		if sh.name == "" {
			return m.shapes["dynamodb."+sh.sdk].name
		}
		return sh.name
	}
	if e := m.enums[k]; e != nil {
		if e.name == "" {
			return m.enums["dynamodb."+e.sdk].name
		}
		return e.name
	}
	log.Fatalf("unknown %s", k)
	return ""
}

// goType renders the api field type for an SDK field type.
func (m *model) goType(rt reflect.Type, fieldName string, top bool) string {
	if rt == ddbAV || rt == stAV {
		if top {
			return "*types.AV"
		}
		return "types.AV"
	}
	switch rt.Kind() {
	case reflect.Pointer:
		if rt.Elem() == tTime {
			return "*Timestamp"
		}
		if rt.Elem().Kind() == reflect.Struct {
			return "*" + m.goName(key(rt.Elem()))
		}
		return "*" + m.goType(rt.Elem(), fieldName, false)
	case reflect.Slice:
		if rt.Elem().Kind() == reflect.Uint8 {
			return "[]byte"
		}
		return "[]" + m.goType(rt.Elem(), fieldName, false)
	case reflect.Map:
		if rt.Elem() == ddbAV || rt.Elem() == stAV {
			if fieldName == "ExpressionAttributeValues" {
				return "types.Values"
			}
			return "types.Item"
		}
		return "map[string]" + m.goType(rt.Elem(), fieldName, false)
	case reflect.Struct:
		return m.goName(key(rt))
	case reflect.String:
		if rt.PkgPath() != "" {
			name := m.goName(key(rt))
			if top {
				return "*" + name
			}
			return name
		}
		return "string"
	case reflect.Float64:
		// api.Double encodes as DynamoDB does ("1.0", not "1").
		return "Double"
	case reflect.Bool, reflect.Int32, reflect.Int64:
		return rt.Kind().String()
	}
	log.Fatalf("goType: unsupported %v", rt)
	return ""
}

// ---------------------------------------------------------------------------
// Emission.

func synopsis(text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return ""
	}
	var p doc.Package
	s := p.Synopsis(text)
	s = strings.Join(strings.Fields(s), " ")
	if strings.HasSuffix(s, ":") {
		// The SDK sentence introduces a list we do not copy.
		s = strings.TrimSuffix(s, ":")
		for _, w := range []string{" where", " as follows", " the following"} {
			s = strings.TrimSuffix(s, w)
		}
		s = strings.TrimSuffix(s, ",") + " (see the DynamoDB API reference)."
	}
	return s
}

func wrap(prefix, text string, width int) string {
	var b strings.Builder
	line := prefix
	for _, w := range strings.Fields(text) {
		if len(line)+1+len(w) > width && line != prefix {
			b.WriteString(line + "\n")
			line = prefix
		}
		if line == prefix {
			line += " " + w
		} else {
			line += " " + w
		}
	}
	if line != prefix {
		b.WriteString(line + "\n")
	}
	return b.String()
}

func (m *model) writeShape(b *bytes.Buffer, sh *shape) {
	head := sh.name + " is the DynamoDB " + sh.sdk + " shape."
	if sh.svc == "streams" {
		head = sh.name + " is the DynamoDB Streams " + sh.sdk + " shape."
	}
	if sh.opName != "" {
		target := targetDDB
		if sh.svc == "streams" {
			target = targetST
		}
		if sh.isIn {
			head = fmt.Sprintf("%s is the request body of %s (X-Amz-Target %s.%s).", sh.name, sh.opName, target, sh.opName)
		} else {
			head = fmt.Sprintf("%s is the response body of %s.", sh.name, sh.opName)
		}
	}
	b.WriteString(wrap("//", head, 90))
	docText := synopsis(sh.doc)
	if sh.opName != "" && sh.isIn {
		docText = synopsis(m.src[sh.svc].opDocs[sh.opName])
	}
	if docText != "" && !strings.HasPrefix(docText, "Code generated") {
		b.WriteString("//\n")
		b.WriteString(wrap("//", docText, 90))
	}
	fmt.Fprintf(b, "type %s struct {\n", sh.name)
	for i, f := range sh.fields {
		if i > 0 {
			b.WriteString("\n")
		}
		if s := synopsis(f.doc); s != "" {
			b.WriteString(wrap("\t//", s, 90))
		}
		if f.Required {
			if synopsis(f.doc) != "" {
				b.WriteString("\t//\n")
			}
			b.WriteString("\t// Required.\n")
		}
		typ := m.goType(f.rt, f.Go, true)
		tag := f.JSON + ",omitzero"
		switch f.rt.Kind() {
		case reflect.Bool, reflect.Int32, reflect.Int64, reflect.Float64:
			if m.inputReach[sh.key] {
				// Non-pointer in the SDK (member with a default), but sent by clients:
				// keep a pointer so that absence stays visible.
				typ = "*" + typ
			} else {
				// Output-only member with a default: DynamoDB always sends it.
				tag = f.JSON
			}
		}
		fmt.Fprintf(b, "\t%s %s `json:%q`\n", f.Go, typ, tag)
	}
	for _, f := range beyondSDK[sh.name] {
		fmt.Fprintf(b, "\n%s\t%s *%s `json:%q`\n", wrap("\t//", f.doc, 90), f.name, f.typ, f.name+",omitzero")
	}
	b.WriteString("}\n\n")
}

type extraField struct{ name, typ, doc string }

// beyondSDK lists the members the service has and the SDK model lacks, by
// shape (TestSDKFieldParity has the same list).
var beyondSDK = map[string][]extraField{
	"CreateTableInput": {{"TableThroughputMode", "BillingMode", "Another name of BillingMode, which wins when both are present. Not in the SDK model."}},
	"UpdateTableInput": {{"TableThroughputMode", "BillingMode", "Another name of BillingMode, which wins when both are present. Not in the SDK model."}},
	"TableDescription": {{"TableThroughputModeSummary", "TableThroughputModeSummary", "The content of BillingModeSummary under the name TableThroughputMode. Not in the SDK model."}},
}

func (m *model) writeEnum(b *bytes.Buffer, e *enum) {
	b.WriteString(wrap("//", e.name+" is the DynamoDB "+map[string]string{"dynamodb": "", "streams": "Streams "}[e.svc]+e.sdk+" enumeration.", 90))
	fmt.Fprintf(b, "type %s string\n\n", e.name)
	fmt.Fprintf(b, "// Values of %s.\nconst (\n", e.name)
	for _, v := range e.values {
		c := e.consts[v]
		if c == "" {
			log.Fatalf("no const for %s %q", e.key, v)
		}
		if e.name != e.sdk {
			c = "Streams" + c
		}
		fmt.Fprintf(b, "\t%s %s = %q\n", c, e.name, v)
	}
	b.WriteString(")\n\n")
	fmt.Fprintf(b, "// Values returns every value of %s known to the SDK model.\n", e.name)
	fmt.Fprintf(b, "func (%s) Values() []%s {\n\treturn []%s{\n", e.name, e.name, e.name)
	for _, v := range e.values {
		fmt.Fprintf(b, "\t\t%q,\n", v)
	}
	b.WriteString("\t}\n}\n\n")
}

const header = "// Code generated by internal/api/testdata/sdkgen from aws-sdk-go-v2 service/dynamodb %s and service/dynamodbstreams %s. DO NOT EDIT.\n\n"

const importMarker = "//IMPORTS\n"

func gofmtWrite(path string, b []byte) {
	imp := ""
	if bytes.Contains(b, []byte("types.")) {
		imp = "import \"github.com/qneyrat/dynafdb/internal/types\"\n\n"
	}
	b = bytes.Replace(b, []byte(importMarker), []byte(imp), 1)
	out, err := format.Source(b)
	if err != nil {
		os.WriteFile(path+".broken", b, 0o644)
		log.Fatalf("format %s: %v", path, err)
	}
	if err := os.WriteFile(path, out, 0o644); err != nil {
		log.Fatal(err)
	}
}

func sdkVersion(path string) string {
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Version}}", path).Output()
	if err != nil {
		log.Fatal(err)
	}
	return strings.TrimSpace(string(out))
}

func main() {
	gen := flag.String("gen", "", "directory of package api to write generated files into")
	fields := flag.String("fields", "", "golden JSON file to write")
	flag.Parse()

	m := &model{
		src:    map[string]*srcInfo{"dynamodb": loadSrc(pkgDDB), "streams": loadSrc(pkgST)},
		shapes: map[string]*shape{},
		enums:  map[string]*enum{},

		inputReach: map[string]bool{},
	}
	for _, o := range ops {
		m.visit(o.in)
		m.visit(o.out)
		m.markInput(o.in)
		in, out := m.shapes[key(o.in)], m.shapes[key(o.out)]
		in.opName, in.isIn = o.name, true
		out.opName = o.name
	}
	m.assignNames()
	vDDB, vST := sdkVersion(pkgDDB), sdkVersion(pkgST)

	if *fields != "" {
		type opj struct {
			Input  string `json:"input"`
			Output string `json:"output"`
		}
		type shj struct {
			Fields []field `json:"fields"`
		}
		g := struct {
			SDK        map[string]string   `json:"sdk"`
			Operations map[string]opj      `json:"operations"`
			Shapes     map[string]shj      `json:"shapes"`
			Enums      map[string][]string `json:"enums"`
		}{
			SDK:        map[string]string{pkgDDB: vDDB, pkgST: vST},
			Operations: map[string]opj{},
			Shapes:     map[string]shj{},
			Enums:      map[string][]string{},
		}
		for _, o := range ops {
			tg := targetDDB
			if o.svc == "streams" {
				tg = targetST
			}
			g.Operations[tg+"."+o.name] = opj{key(o.in), key(o.out)}
		}
		for k, sh := range m.shapes {
			g.Shapes[k] = shj{Fields: append([]field{}, sh.fields...)}
		}
		for k, e := range m.enums {
			g.Enums[k] = e.values
		}
		out, err := json.MarshalIndent(g, "", "  ")
		if err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile(*fields, append(out, '\n'), 0o644); err != nil {
			log.Fatal(err)
		}
	}

	if *gen != "" {
		hdr := fmt.Sprintf(header, vDDB, vST)
		pkgDoc := func(b *bytes.Buffer, what string) {
			b.WriteString(hdr)
			fmt.Fprintf(b, "// This file holds %s.\n// See doc.go for the conventions shared by every generated type.\n\npackage api\n\n", what)
		}
		// Operations (inputs and outputs), one file per service.
		for _, svc := range []string{"dynamodb", "streams"} {
			var b bytes.Buffer
			pkgDoc(&b, map[string]string{"dynamodb": "request and response bodies of the DynamoDB operations", "streams": "request and response bodies of the DynamoDB Streams operations"}[svc])
			b.WriteString(importMarker)
			for _, o := range ops {
				if o.svc != svc {
					continue
				}
				m.writeShape(&b, m.shapes[key(o.in)])
				m.writeShape(&b, m.shapes[key(o.out)])
			}
			name := map[string]string{"dynamodb": "ops_dynamodb_gen.go", "streams": "ops_streams_gen.go"}[svc]
			gofmtWrite(filepath.Join(*gen, name), b.Bytes())
		}
		// Shared shapes.
		var keys []string
		for k, sh := range m.shapes {
			if sh.opName == "" && sh.name != "" {
				keys = append(keys, k)
			}
		}
		sort.Slice(keys, func(i, j int) bool { return m.shapes[keys[i]].name < m.shapes[keys[j]].name })
		var b bytes.Buffer
		pkgDoc(&b, "the structures shared by the DynamoDB and DynamoDB Streams operations")
		b.WriteString(importMarker)
		for _, k := range keys {
			m.writeShape(&b, m.shapes[k])
		}
		gofmtWrite(filepath.Join(*gen, "shapes_gen.go"), b.Bytes())
		// Enums.
		var ek []string
		for k, e := range m.enums {
			if e.name != "" {
				ek = append(ek, k)
			}
		}
		sort.Slice(ek, func(i, j int) bool { return m.enums[ek[i]].name < m.enums[ek[j]].name })
		b.Reset()
		pkgDoc(&b, "the enumerations of the DynamoDB and DynamoDB Streams APIs")
		for _, k := range ek {
			m.writeEnum(&b, m.enums[k])
		}
		gofmtWrite(filepath.Join(*gen, "enums_gen.go"), b.Bytes())
		// Registry.
		b.Reset()
		pkgDoc(&b, "the operation registry")
		b.WriteString("var operations = []Operation{\n")
		for _, o := range ops {
			svc := "ServiceDynamoDB"
			if o.svc == "streams" {
				svc = "ServiceStreams"
			}
			in, out := m.goName(key(o.in)), m.goName(key(o.out))
			fmt.Fprintf(&b, "\t{Service: %s, Name: %q, NewInput: func() any { return new(%s) }, NewOutput: func() any { return new(%s) }},\n", svc, o.name, in, out)
		}
		b.WriteString("}\n")
		gofmtWrite(filepath.Join(*gen, "registry_gen.go"), b.Bytes())
	}
	var streamsShared []string
	for _, sh := range m.shapes {
		if sh.svc == "streams" && sh.name == "" {
			streamsShared = append(streamsShared, sh.sdk)
		} else if sh.svc == "streams" && sh.name != sh.sdk {
			fmt.Fprintf(os.Stderr, "streams shape renamed: %s -> %s\n", sh.sdk, sh.name)
		}
	}
	for _, e := range m.enums {
		if e.svc == "streams" && e.name == "" {
			streamsShared = append(streamsShared, e.sdk)
		} else if e.svc == "streams" && e.name != e.sdk {
			fmt.Fprintf(os.Stderr, "streams enum renamed: %s -> %s\n", e.sdk, e.name)
		}
	}
	sort.Strings(streamsShared)
	fmt.Fprintf(os.Stderr, "%d shapes, %d enums; streams types shared with dynamodb: %v\n", len(m.shapes), len(m.enums), streamsShared)
}
