package export

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// msgTableNameLength is ImportTable's answer to a table name outside 3 to
// 255 UTF-16 units (measured by ExtendDB on DynamoDB).
const msgTableNameLength = "TableName must be at least 3 characters long and at most 255 characters long"

// Compression types.
const (
	compressionNone = "NONE"
	compressionGZIP = "GZIP"
	compressionZSTD = "ZSTD"
)

var (
	bucketPattern    = regexp.MustCompile(`^[a-z0-9A-Z]+[\.\-\w]*[a-z0-9A-Z]+$`)
	ownerPattern     = regexp.MustCompile(`^[0-9]{12}$`)
	tokenPattern     = regexp.MustCompile(`^[^\$]+$`)
	delimiterPattern = regexp.MustCompile(`^[,;:|\t ]$`)
	namePattern      = regexp.MustCompile(`^[a-zA-Z0-9_.-]+$`)
)

// Import is an import task ('i', id).
type Import struct {
	ID          string                       `json:"id"`
	Table       string                       `json:"table"`
	TableID     string                       `json:"tableId"`
	Status      string                       `json:"status"`
	Bucket      string                       `json:"bucket"`
	Owner       string                       `json:"owner,omitempty"`
	KeyPrefix   string                       `json:"keyPrefix,omitempty"`
	Format      string                       `json:"format"`
	Compression string                       `json:"compression"`
	Options     *api.InputFormatOptions      `json:"options,omitempty"`
	Params      *api.TableCreationParameters `json:"params"`
	ClientToken string                       `json:"clientToken"`
	StartMs     int64                        `json:"startMs"`
	EndMs       int64                        `json:"endMs,omitempty"`
	Objects     int                          `json:"objects,omitempty"`
	// Final counters (live ones are atomic adds under ('in', id)).
	Processed, Imported, Errors, ProcessedBytes int64
	FailureCode                                 string `json:"failureCode,omitempty"`
	FailureMessage                              string `json:"failureMessage,omitempty"`
}

func (s *Service) importARN(table, id string) string { return s.cat.TableARN(table) + "/import/" + id }

func (s *Service) describeImport(tr fdb.ReadTransaction, im *Import) (*api.ImportTableDescription, error) {
	d := &api.ImportTableDescription{
		ImportArn:               api.Ptr(s.importARN(im.Table, im.ID)),
		ImportStatus:            api.Ptr(api.ImportStatus(im.Status)),
		TableArn:                api.Ptr(s.cat.TableARN(im.Table)),
		TableId:                 api.Ptr(im.TableID),
		ClientToken:             api.Ptr(im.ClientToken),
		S3BucketSource:          s.source(im),
		InputFormat:             api.Ptr(api.InputFormat(im.Format)),
		InputCompressionType:    api.Ptr(api.InputCompressionType(im.Compression)),
		InputFormatOptions:      im.Options,
		TableCreationParameters: im.Params,
		StartTime:               api.NewTimestamp(time.UnixMilli(im.StartMs)),
		ProcessedItemCount:      im.Processed,
		ImportedItemCount:       im.Imported,
		ErrorCount:              im.Errors,
	}
	if im.Status == statusInProgress && tr != nil {
		var err error
		if d.ProcessedItemCount, err = readInt(tr, s.key("in", im.ID, "p")); err != nil {
			return nil, err
		}
		if d.ImportedItemCount, err = readInt(tr, s.key("in", im.ID, "i")); err != nil {
			return nil, err
		}
		if d.ErrorCount, err = readInt(tr, s.key("in", im.ID, "e")); err != nil {
			return nil, err
		}
	} else {
		d.EndTime = api.NewTimestamp(time.UnixMilli(im.EndMs))
		d.ProcessedSizeBytes = api.Ptr(im.ProcessedBytes)
	}
	if im.FailureCode != "" {
		d.FailureCode = api.Ptr(im.FailureCode)
		d.FailureMessage = api.Ptr(im.FailureMessage)
	}
	return d, nil
}

func (s *Service) source(im *Import) *api.S3BucketSource {
	src := &api.S3BucketSource{S3Bucket: api.Ptr(im.Bucket)}
	if im.Owner != "" {
		src.S3BucketOwner = api.Ptr(im.Owner)
	}
	if im.KeyPrefix != "" {
		src.S3KeyPrefix = api.Ptr(im.KeyPrefix)
	}
	return src
}

// ---- ImportTable.

// createInput turns TableCreationParameters into the CreateTable request
// the catalog validates.
func createInput(p *api.TableCreationParameters) *api.CreateTableInput {
	return &api.CreateTableInput{
		TableName: p.TableName, AttributeDefinitions: p.AttributeDefinitions, KeySchema: p.KeySchema,
		BillingMode: p.BillingMode, GlobalSecondaryIndexes: p.GlobalSecondaryIndexes,
		OnDemandThroughput: p.OnDemandThroughput, ProvisionedThroughput: p.ProvisionedThroughput,
		SSESpecification: p.SSESpecification,
	}
}

var constraintPath = regexp.MustCompile(`' at '([a-zA-Z][a-zA-Z0-9.]*)' failed to satisfy constraint: `)

// prefixPaths puts "tableCreationParameters." before the member paths of
// a CreateTable validation message, as ImportTable reports them (measured
// by ExtendDB on DynamoDB, 2026-12-04 and 2026-12-08), except keySchema,
// which the service leaves bare. With one clause only the last path is
// the member's (a value may itself hold "' at '...").
func prefixPaths(msg string) string {
	fix := func(path string) string {
		if path == "keySchema" || strings.HasPrefix(path, "tableCreationParameters.") {
			return path
		}
		return "tableCreationParameters." + path
	}
	locs := constraintPath.FindAllStringSubmatchIndex(msg, -1)
	if len(locs) == 0 {
		return msg
	}
	if strings.HasPrefix(msg, "1 validation error detected: ") {
		locs = locs[len(locs)-1:]
	}
	var b strings.Builder
	last := 0
	for _, l := range locs {
		b.WriteString(msg[last:l[2]])
		b.WriteString(fix(msg[l[2]:l[3]]))
		last = l[3]
	}
	b.WriteString(msg[last:])
	return b.String()
}

// ImportTable creates a table (CREATING) from TableCreationParameters and
// starts the import of the S3 objects under S3KeyPrefix: KindList lists
// them, KindLoad imports them in parallel, one task per object, and the
// last task sets the table ACTIVE and the import COMPLETED, or FAILED with
// ItemValidationError when rows were refused (the rows imported stay).
func (s *Service) ImportTable(ctx context.Context, in *api.ImportTableInput) (*api.ImportTableOutput, error) {
	ctx = context.WithoutCancel(ctx)
	var v violations
	if in.InputFormat == nil {
		v.null("inputFormat")
	} else {
		v.enum(string(*in.InputFormat), "inputFormat", []string{formatJSON, formatION, formatCSV})
	}
	if in.S3BucketSource == nil {
		v.null("s3BucketSource")
	} else {
		src := in.S3BucketSource
		if src.S3Bucket == nil {
			v.null("s3BucketSource.s3Bucket")
		} else if utf8.RuneCountInString(*src.S3Bucket) > 255 {
			v.add(*src.S3Bucket, "s3BucketSource.s3Bucket", "Member must have length less than or equal to 255")
		} else if !bucketPattern.MatchString(*src.S3Bucket) {
			v.add(*src.S3Bucket, "s3BucketSource.s3Bucket", `Member must satisfy regular expression pattern: ^[a-z0-9A-Z]+[\.\-\w]*[a-z0-9A-Z]+$`)
		}
		if src.S3BucketOwner != nil && !ownerPattern.MatchString(*src.S3BucketOwner) {
			v.add(*src.S3BucketOwner, "s3BucketSource.s3BucketOwner", "Member must satisfy regular expression pattern: [0-9]{12}")
		}
		if src.S3KeyPrefix != nil && utf8.RuneCountInString(*src.S3KeyPrefix) > 1024 {
			v.add(*src.S3KeyPrefix, "s3BucketSource.s3KeyPrefix", "Member must have length less than or equal to 1024")
		}
	}
	if in.TableCreationParameters == nil {
		v.null("tableCreationParameters")
	} else {
		p := in.TableCreationParameters
		if p.AttributeDefinitions == nil {
			v.null("tableCreationParameters.attributeDefinitions")
		}
		if p.KeySchema == nil {
			v.null("tableCreationParameters.keySchema")
		}
		if p.TableName == nil {
			v.null("tableCreationParameters.tableName")
		}
	}
	if in.InputCompressionType != nil {
		v.enum(string(*in.InputCompressionType), "inputCompressionType", []string{compressionGZIP, compressionZSTD, compressionNone})
	}
	if in.ClientToken != nil && !tokenPattern.MatchString(*in.ClientToken) {
		v.add(*in.ClientToken, "clientToken", `Member must satisfy regular expression pattern: ^[^\$]+$`)
	}
	if o := in.InputFormatOptions; o != nil && o.Csv != nil {
		if d := o.Csv.Delimiter; d != nil && !delimiterPattern.MatchString(*d) {
			v.add(*d, "inputFormatOptions.csv.delimiter", "Member must satisfy regular expression pattern: [,;:|\\t ]")
		}
		if h := o.Csv.HeaderList; h != nil && (len(h) < 1 || len(h) > 255) {
			v.add(fmt.Sprint(h), "inputFormatOptions.csv.headerList", "Member must have length less than or equal to 255") // not verified
		}
	}
	if err := v.err(); err != nil {
		return nil, err
	}
	// The table name: the service's own length sentence (UTF-16 units),
	// then the model clauses with the member path (measured by ExtendDB on
	// DynamoDB, tests/test_import_table_creation_parameters.py).
	name := *in.TableCreationParameters.TableName
	if n := len(utf16.Encode([]rune(name))); n < 3 || n > 255 {
		return nil, validation(msgTableNameLength)
	}
	if utf8.RuneCountInString(name) < 3 {
		v.add(name, "tableCreationParameters.tableName", "Member must have length greater than or equal to 3")
	}
	if !namePattern.MatchString(name) {
		v.add(name, "tableCreationParameters.tableName", "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+")
	}
	if err := v.err(); err != nil {
		return nil, err
	}
	if err := checkCreation(in.TableCreationParameters); err != nil {
		return nil, err
	}
	t, err := catalog.ValidateCreate(createInput(in.TableCreationParameters))
	if err != nil {
		var pe *protocol.Error
		if errors.As(err, &pe) {
			pe2 := *pe
			pe2.Message = prefixPaths(pe.Message)
			return nil, &pe2
		}
		return nil, err
	}
	if err := s.checkBucket(*in.S3BucketSource.S3Bucket, deref(in.S3BucketSource.S3KeyPrefix)); err != nil {
		return nil, err
	}
	now := s.cfg.Now()
	t.ID, t.CreatedAt, t.Status = catalog.NewID(), now, catalog.StatusCreating
	if t.Billing.Mode == catalog.BillingPayPerRequest {
		t.Billing.LastUpdateToPayPerRequest = now
	}
	for _, ix := range t.Indexes() {
		ix.CreatedAt = now
	}
	im := &Import{ID: newID(now.UnixMilli()), Table: t.Name, TableID: t.ID, Status: statusInProgress,
		Bucket: *in.S3BucketSource.S3Bucket, Owner: deref(in.S3BucketSource.S3BucketOwner), KeyPrefix: deref(in.S3BucketSource.S3KeyPrefix),
		Format: string(*in.InputFormat), Compression: compressionNone, Options: in.InputFormatOptions, Params: in.TableCreationParameters,
		StartMs: now.UnixMilli()}
	if in.InputCompressionType != nil {
		im.Compression = string(*in.InputCompressionType)
	}
	token := deref(in.ClientToken)
	if token == "" {
		token = protocol.NewUUID()
	}
	im.ClientToken = token
	hashIn := *in
	hashIn.ClientToken = nil
	hash := requestHash(hashIn)
	out, err := fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (*api.ImportTableDescription, error) {
		cur, err := getJSON[Import](tr, s.key("i", im.ID))
		if err != nil {
			return nil, err
		}
		if cur == nil {
			tok, err := getJSON[tokenRecord](tr, s.key("it", token))
			if err != nil {
				return nil, err
			}
			if tok != nil && now.UnixMilli()-tok.Ms <= tokenWindow.Milliseconds() {
				if tok.Hash != hash {
					return nil, ddbError("ImportConflictException", msgImportConflict)
				}
				if cur, err = getJSON[Import](tr, s.key("i", tok.ID)); err != nil {
					return nil, err
				}
			}
		}
		if cur != nil {
			return s.describeImport(tr, cur)
		}
		if _, err := s.cat.CreateTx(tr, t); err != nil {
			return nil, err
		}
		if err := putJSON(tr, s.key("i", im.ID), im); err != nil {
			return nil, err
		}
		tr.Set(s.key("io", im.StartMs, im.ID), nil)
		if err := putJSON(tr, s.key("it", token), tokenRecord{ID: im.ID, Hash: hash, Ms: im.StartMs}); err != nil {
			return nil, err
		}
		if err := s.enqueue(tr, KindList, jobParams{ID: im.ID}, nil); err != nil {
			return nil, err
		}
		return s.describeImport(nil, im)
	})
	if err != nil {
		return nil, err
	}
	return &api.ImportTableOutput{ImportTableDescription: out}, nil
}

// checkCreation makes the TableCreationParameters checks whose answers
// ExtendDB measured on DynamoDB (tests/test_import_table_creation_parameters.py,
// 2026-12-04 and 2026-12-08), worded unlike DynamoDB Local's CreateTable:
// the model constraints of the index names and capacity units with their
// paths, then the PAY_PER_REQUEST throughput, duplicate index, INCLUDE
// projection and undefined key checks. The order between these checks is
// ours (each was measured alone). Everything else is CreateTable's.
func checkCreation(p *api.TableCreationParameters) error {
	var v violations
	units := func(pt *api.ProvisionedThroughput, path string) {
		if pt == nil {
			return
		}
		if pt.ReadCapacityUnits != nil && *pt.ReadCapacityUnits < 1 {
			v.add(fmt.Sprint(*pt.ReadCapacityUnits), path+".readCapacityUnits", "Member must have value greater than or equal to 1")
		}
		if pt.WriteCapacityUnits != nil && *pt.WriteCapacityUnits < 1 {
			v.add(fmt.Sprint(*pt.WriteCapacityUnits), path+".writeCapacityUnits", "Member must have value greater than or equal to 1")
		}
	}
	for i, g := range p.GlobalSecondaryIndexes {
		path := fmt.Sprintf("tableCreationParameters.globalSecondaryIndexes.%d.member", i+1)
		if g.IndexName != nil {
			name := *g.IndexName
			if n := utf8.RuneCountInString(name); n < 3 {
				v.add(name, path+".indexName", "Member must have length greater than or equal to 3")
			} else if n > 255 {
				v.add(name, path+".indexName", "Member must have length less than or equal to 255")
			}
			if !namePattern.MatchString(name) {
				v.add(name, path+".indexName", "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+")
			}
		}
		units(g.ProvisionedThroughput, path+".provisionedThroughput")
	}
	units(p.ProvisionedThroughput, "tableCreationParameters.provisionedThroughput")
	if len(p.KeySchema) > 2 {
		// The service names keySchema without its parent and renders the
		// value as its own object dump: only the end was measured.
		var parts []string
		for _, k := range p.KeySchema {
			parts = append(parts, fmt.Sprintf("KeySchemaElement(AttributeName=%s, KeyType=%s)", deref(k.AttributeName), keyTypeOf(k)))
		}
		v.add("["+strings.Join(parts, ", ")+"]", "keySchema", "Member must have length less than or equal to 2")
	}
	if err := v.err(); err != nil {
		return err
	}
	const invalid = "One or more parameter values were invalid: "
	if p.BillingMode != nil && *p.BillingMode == api.BillingModePayPerRequest {
		if p.ProvisionedThroughput != nil {
			return validation(invalid + "Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST")
		}
		for _, g := range p.GlobalSecondaryIndexes {
			if g.ProvisionedThroughput != nil {
				return validation(invalid + "ProvisionedThroughput should not be specified for index: " + deref(g.IndexName) + " when BillingMode is PAY_PER_REQUEST")
			}
		}
	}
	seen := map[string]bool{}
	for _, g := range p.GlobalSecondaryIndexes {
		n := deref(g.IndexName)
		if seen[n] {
			return validation(invalid + "Duplicate index name: " + n)
		}
		seen[n] = true
	}
	for _, g := range p.GlobalSecondaryIndexes {
		if g.Projection != nil && g.Projection.ProjectionType != nil && *g.Projection.ProjectionType == api.ProjectionTypeInclude && len(g.Projection.NonKeyAttributes) == 0 {
			return validation(invalid + "ProjectionType is INCLUDE, but NonKeyAttributes is not specified")
		}
	}
	defined := map[string]bool{}
	var defs []string
	for _, d := range p.AttributeDefinitions {
		defined[deref(d.AttributeName)] = true
		defs = append(defs, deref(d.AttributeName))
	}
	var missing []string
	addKeys := func(ks []api.KeySchemaElement) {
		for _, k := range ks {
			if n := deref(k.AttributeName); !defined[n] && !slices.Contains(missing, n) {
				missing = append(missing, n)
			}
		}
	}
	addKeys(p.KeySchema)
	for _, g := range p.GlobalSecondaryIndexes {
		addKeys(g.KeySchema)
	}
	if len(missing) > 0 {
		return validation(invalid + "Some index key attributes are not defined in AttributeDefinitions. Keys: [" + strings.Join(missing, ", ") + "], AttributeDefinitions: [" + strings.Join(defs, ", ") + "]")
	}
	return nil
}

func keyTypeOf(k api.KeySchemaElement) string {
	if k.KeyType == nil {
		return "null"
	}
	return string(*k.KeyType)
}

// ---- Jobs.

type listState struct {
	Token string `json:"token,omitempty"`
	N     int    `json:"n"`
}

// listStep lists one page of source objects and records them.
func (s *Service) listStep(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decodeParams(task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	im, err := getJSON[Import](tr, s.key("i", p.ID))
	if err != nil || im == nil || im.Status != statusInProgress {
		return jobs.Step{Done: true}, err
	}
	var st listState
	if len(task.State) > 0 {
		if err := json.Unmarshal(task.State, &st); err != nil {
			return jobs.Step{}, err
		}
	}
	objs, next, err := s.cfg.Objects.List(ctx, im.Bucket, im.KeyPrefix, st.Token)
	if err != nil {
		var oe *ObjectError
		if errors.As(err, &oe) && oe.Permanent() {
			return s.failImport(tr, im, failureCode(err), err.Error()) // not verified
		}
		return jobs.Step{}, err
	}
	for _, o := range objs {
		if strings.HasSuffix(o.Key, "/") {
			continue // a folder marker
		}
		if st.N >= s.cfg.MaxObjects {
			return s.failImport(tr, im, "InvalidS3Source", fmt.Sprintf("The import source has more than %d objects", s.cfg.MaxObjects)) // not verified
		}
		if err := putJSON(tr, s.key("if", p.ID, int64(st.N)), o); err != nil {
			return jobs.Step{}, err
		}
		st.N++
	}
	st.Token = next
	state, _ := json.Marshal(st)
	if next == "" {
		if st.N == 0 {
			return s.failImport(tr, im, "InvalidS3Source", "No objects found under the S3 key prefix") // not verified
		}
		im.Objects = st.N
		if err := putJSON(tr, s.key("i", im.ID), im); err != nil {
			return jobs.Step{}, err
		}
		return jobs.Step{State: state, Done: true}, nil
	}
	return jobs.Step{State: state}, nil
}

func (s *Service) listDone(_ context.Context, tr fdb.Transaction, j *jobs.Job) error {
	p, err := decodeParams(j)
	if err != nil {
		return err
	}
	im, err := getJSON[Import](tr, s.key("i", p.ID))
	if err != nil || im == nil || im.Status != statusInProgress {
		return err
	}
	ranges := make([][2][]byte, im.Objects)
	for i := range ranges {
		ranges[i] = [2][]byte{{}, {}}
	}
	return s.enqueue(tr, KindLoad, p, ranges)
}

// csvKinds are the declared types of the key attributes of the table and
// of its indexes: a CSV column with one of these names takes that type,
// every other one is a string.
func csvKinds(params *api.TableCreationParameters) map[string]types.Kind {
	out := map[string]types.Kind{}
	if params == nil {
		return out
	}
	for _, d := range params.AttributeDefinitions {
		if d.AttributeName != nil && d.AttributeType != nil {
			out[*d.AttributeName] = types.KindFromString(string(*d.AttributeType))
		}
	}
	return out
}

// openRows opens source object o of an import.
func (s *Service) openRows(ctx context.Context, im *Import, o Object) (rowReader, func(), error) {
	body, err := s.cfg.Objects.Get(ctx, im.Bucket, o.Key)
	if err != nil {
		return nil, nil, err
	}
	r, closeZ, err := decompress(body, im.Compression)
	if err != nil {
		_ = body.Close()
		return nil, nil, &rowError{msg: "Cannot decompress " + o.Key + ": " + err.Error(), fatal: true}
	}
	closer := func() { closeZ(); _ = body.Close() }
	switch im.Format {
	case formatCSV:
		var header []string
		delim := ','
		if im.Options != nil && im.Options.Csv != nil {
			header = im.Options.Csv.HeaderList
			if im.Options.Csv.Delimiter != nil {
				delim, _ = utf8.DecodeRuneInString(*im.Options.Csv.Delimiter)
			}
		}
		return newCSVReader(r, delim, header, csvKinds(im.Params)), closer, nil
	case formatION:
		return newIonReader(r), closer, nil
	}
	return newJSONReader(r), closer, nil
}

type row struct {
	item types.Item
	err  *rowError
}

// openFile is a source object being read by this process: the reader
// positioned after pos rows, and the batch of rows read last (from
// batchStart), kept until the step that applies it commits.
type openFile struct {
	mu         sync.Mutex
	r          rowReader
	close      func()
	pos        int
	batchStart int
	batch      []row
	end        bool // the batch reaches the end of the file (or a row that ends it)
}

// fileCache keeps the open source objects of the import tasks this
// process runs, so that a step continues reading where the last one
// stopped. Another process taking a task over opens the object again and
// skips the rows already imported.
type fileCache struct {
	mu    sync.Mutex
	max   int
	files map[string]*openFile
	order []string
}

// release closes the object once no step reads it.
func (f *openFile) release() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.close != nil {
		f.close()
	}
	f.r, f.close, f.batch, f.pos = nil, nil, nil, -1
}

func newFileCache(max int) *fileCache { return &fileCache{max: max, files: map[string]*openFile{}} }

func (c *fileCache) get(k string) *openFile {
	c.mu.Lock()
	defer c.mu.Unlock()
	f := c.files[k]
	if f == nil {
		f = &openFile{pos: -1}
		c.files[k] = f
		c.order = append(c.order, k)
		for len(c.order) > c.max {
			old := c.order[0]
			c.order = c.order[1:]
			if of := c.files[old]; of != nil {
				go of.release() // after the step using it, if any
			}
			delete(c.files, old)
		}
	}
	return f
}

func (c *fileCache) drop(k string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if f := c.files[k]; f != nil {
		go f.release()
	}
	delete(c.files, k)
	for i, o := range c.order {
		if o == k {
			c.order = append(c.order[:i], c.order[i+1:]...)
			break
		}
	}
}

// batchAt returns the rows of the file from row pos: the batch kept from
// a step that did not commit, or the next rows read.
func (s *Service) batchAt(ctx context.Context, im *Import, o Object, k string, pos int) ([]row, bool, error) {
	f := s.files.get(k)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.batch != nil && f.batchStart == pos {
		return f.batch, f.end, nil
	}
	if f.r == nil || f.pos != pos || f.end {
		if f.close != nil {
			f.close()
		}
		f.r, f.close, f.batch, f.end = nil, nil, nil, false
		r, closer, err := s.openRows(ctx, im, o)
		if err != nil {
			var re *rowError
			var oe *ObjectError
			switch {
			case errors.As(err, &re):
			case errors.As(err, &oe) && oe.Permanent():
				re = &rowError{msg: err.Error(), fatal: true}
			default:
				return nil, false, err
			}
			f.batchStart, f.batch, f.end, f.pos = pos, []row{{err: re}}, true, pos+1
			return f.batch, true, nil
		}
		f.r, f.close, f.pos = r, closer, 0
		for f.pos < pos {
			if _, err := f.r.Next(); err != nil {
				var re *rowError
				if !errors.As(err, &re) {
					f.close()
					f.r, f.close = nil, nil
					return nil, false, err
				}
			}
			f.pos++
		}
	}
	var batch []row
	size := 0
	end := false
	for len(batch) < s.cfg.ImportRows && size < s.cfg.ImportBytes {
		it, err := f.r.Next()
		if err == io.EOF {
			end = true
			break
		}
		if err != nil {
			var re *rowError
			if !errors.As(err, &re) {
				f.close()
				f.r, f.close, f.pos = nil, nil, -1
				return nil, false, err
			}
			batch = append(batch, row{err: re})
			if re.fatal {
				end = true
				break
			}
			continue
		}
		batch = append(batch, row{item: it})
		size += types.ItemSize(it)
	}
	f.batchStart, f.batch, f.end = pos, batch, end
	f.pos = pos + len(batch)
	return batch, end, nil
}

func cursorInt(c []byte) int {
	n := 0
	for _, b := range c {
		n = n<<8 | int(b)
	}
	return n
}

func intCursor(n int) []byte {
	return []byte{byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n)}
}

// loadStep imports up to ImportRows rows of one source object.
func (s *Service) loadStep(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decodeParams(task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	im, err := getJSON[Import](tr, s.key("i", p.ID))
	if err != nil || im == nil || im.Status != statusInProgress {
		return jobs.Step{Done: true}, err
	}
	t, err := s.cat.Lookup(tr, im.Table)
	if err != nil {
		return jobs.Step{}, err
	}
	if t == nil || t.ID != im.TableID || t.Status != catalog.StatusCreating {
		return jobs.Step{Done: true}, nil // table deleted meanwhile
	}
	o, err := getJSON[Object](tr, s.key("if", p.ID, int64(task.Index)))
	if err != nil || o == nil {
		return jobs.Step{Done: true}, err
	}
	k := fmt.Sprintf("%s/%d", p.ID, task.Index)
	pos := cursorInt(task.Cursor)
	batch, end, err := s.batchAt(ctx, im, *o, k, pos)
	if err != nil {
		return jobs.Step{}, err
	}
	var processed, imported, errs int64
	tx := engine.NewTx(tr, engine.Origin{Op: "ImportTable", Service: true}, s.cfg.Now())
	written := map[string]engine.Stored{}
	for _, r := range batch {
		processed++
		if r.err != nil {
			errs++
			continue
		}
		op, err := s.eng.PreparePut(t, &api.PutItemInput{TableName: api.Ptr(t.Name), Item: r.item})
		if err != nil {
			errs++ // refused like PutItem would refuse it
			continue
		}
		pk, err := keys.ItemPrefix(nil, t.KeySchema, op.Key)
		if err != nil {
			errs++
			continue
		}
		old, seen := written[string(pk)]
		if !seen {
			if old, err = engine.ReadItem(tr, t, op.Key); err != nil {
				return jobs.Step{}, err
			}
		}
		size := types.ItemSize(op.Item)
		if _, err := s.eng.Apply(ctx, tx, &engine.Checked{Op: op, Table: t, Old: old, New: op.Item, NewSize: size}); err != nil {
			return jobs.Step{}, err
		}
		written[string(pk)] = engine.Stored{Item: op.Item, Size: size}
		imported++
	}
	addInt(tr, s.key("in", p.ID, "p"), processed)
	addInt(tr, s.key("in", p.ID, "i"), imported)
	addInt(tr, s.key("in", p.ID, "e"), errs)
	if end {
		addInt(tr, s.key("in", p.ID, "b"), o.Size)
		s.files.drop(k) // a replayed last step reopens the object and skips the rows
		return jobs.Step{Done: true}, nil
	}
	return jobs.Step{Cursor: intCursor(pos + len(batch))}, nil
}

// loadDone runs with the last task: the table becomes ACTIVE and the import
// COMPLETED, or FAILED with ItemValidationError when rows were refused.
func (s *Service) loadDone(_ context.Context, tr fdb.Transaction, j *jobs.Job) error {
	p, err := decodeParams(j)
	if err != nil {
		return err
	}
	im, err := getJSON[Import](tr, s.key("i", p.ID))
	if err != nil || im == nil || im.Status != statusInProgress {
		return err
	}
	if err := s.counters(tr, im); err != nil {
		return err
	}
	im.Status, im.EndMs = statusCompleted, s.cfg.Now().UnixMilli()
	if im.Errors > 0 {
		im.Status, im.FailureCode, im.FailureMessage = statusFailed, "ItemValidationError", msgItemValidation
	}
	if err := s.activate(tr, im); err != nil {
		return err
	}
	return putJSON(tr, s.key("i", im.ID), im)
}

func (s *Service) counters(tr fdb.Transaction, im *Import) error {
	var err error
	for _, c := range []struct {
		f *int64
		k string
	}{{&im.Processed, "p"}, {&im.Imported, "i"}, {&im.Errors, "e"}, {&im.ProcessedBytes, "b"}} {
		if *c.f, err = readInt(tr, s.key("in", im.ID, c.k)); err != nil {
			return err
		}
	}
	return nil
}

// activate makes the import's table ACTIVE.
func (s *Service) activate(tr fdb.Transaction, im *Import) error {
	cur, err := s.cat.ReadForUpdate(tr, im.Table)
	if err != nil || cur == nil || cur.ID != im.TableID || cur.Status != catalog.StatusCreating {
		return err
	}
	_, err = s.cat.MutateTx(tr, im.Table, func(_ fdb.Transaction, t *catalog.Table) error {
		t.Status = catalog.StatusActive
		return nil
	})
	return err
}

// failImport ends an import FAILED before its rows are read (source
// unreadable); the table becomes ACTIVE, empty.
func (s *Service) failImport(tr fdb.Transaction, im *Import, code, msg string) (jobs.Step, error) {
	if err := s.counters(tr, im); err != nil {
		return jobs.Step{}, err
	}
	im.Status, im.EndMs, im.FailureCode, im.FailureMessage = statusFailed, s.cfg.Now().UnixMilli(), code, msg
	if err := s.activate(tr, im); err != nil {
		return jobs.Step{}, err
	}
	return jobs.Step{Done: true}, putJSON(tr, s.key("i", im.ID), im)
}

// endImport ends an import FAILED (OnFail hooks): the table becomes ACTIVE
// with the rows imported so far.
func (s *Service) endImport(tr fdb.Transaction, id string, cause error) error {
	im, err := getJSON[Import](tr, s.key("i", id))
	if err != nil || im == nil || im.Status != statusInProgress {
		return err
	}
	_, err = s.failImport(tr, im, failureCode(cause), cause.Error())
	return err
}

// ---- DescribeImport, ListImports.

// DescribeImport describes an import by its ARN.
func (s *Service) DescribeImport(ctx context.Context, in *api.DescribeImportInput) (*api.DescribeImportOutput, error) {
	if in.ImportArn == nil {
		return nil, validation("1 validation error detected: Value null at 'importArn' failed to satisfy constraint: Member must not be null")
	}
	arn := *in.ImportArn
	if n := len(arn); n < 37 || n > 1024 {
		var v violations
		if n < 37 {
			v.add(arn, "importArn", "Member must have length greater than or equal to 37")
		} else {
			v.add(arn, "importArn", "Member must have length less than or equal to 1024")
		}
		return nil, v.err()
	}
	notFound := ddbError("ImportNotFoundException", "Import not found: "+arn) // not verified
	table, id, ok := parseResourceARN(arn, "import")
	if !ok {
		return nil, notFound
	}
	d, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (*api.ImportTableDescription, error) {
		im, err := getJSON[Import](tr, s.key("i", id))
		if err != nil || im == nil || im.Table != table || s.importARN(im.Table, im.ID) != arn {
			return nil, err
		}
		return s.describeImport(tr, im)
	})
	if err != nil {
		return nil, err
	}
	if d == nil {
		return nil, notFound
	}
	return &api.DescribeImportOutput{ImportTableDescription: d}, nil
}

// ListImports lists imports, newest first, optionally into one table.
func (s *Service) ListImports(ctx context.Context, in *api.ListImportsInput) (*api.ListImportsOutput, error) {
	limit := 25
	var v violations
	if in.PageSize != nil {
		if *in.PageSize < 1 {
			v.add(fmt.Sprint(*in.PageSize), "pageSize", "Member must have value greater than or equal to 1")
		} else if *in.PageSize > 25 {
			v.add(fmt.Sprint(*in.PageSize), "pageSize", "Member must have value less than or equal to 25")
		} else {
			limit = int(*in.PageSize)
		}
	}
	if err := v.err(); err != nil {
		return nil, err
	}
	table := ""
	if in.TableArn != nil {
		t, err := s.tableFromARN(*in.TableArn)
		if err != nil {
			return nil, err
		}
		table = t
	}
	vals, next, err := s.page(ctx, "io", "i", in.NextToken, limit, func(v []byte) bool {
		var im Import
		return json.Unmarshal(v, &im) == nil && (table == "" || im.Table == table)
	})
	if err != nil {
		return nil, err
	}
	out := &api.ListImportsOutput{ImportSummaryList: []api.ImportSummary{}, NextToken: next}
	for _, v := range vals {
		var im Import
		if err := json.Unmarshal(v, &im); err != nil {
			return nil, err
		}
		sum := api.ImportSummary{ImportArn: api.Ptr(s.importARN(im.Table, im.ID)), ImportStatus: api.Ptr(api.ImportStatus(im.Status)),
			InputFormat: api.Ptr(api.InputFormat(im.Format)), S3BucketSource: s.source(&im), StartTime: api.NewTimestamp(time.UnixMilli(im.StartMs)),
			TableArn: api.Ptr(s.cat.TableARN(im.Table))}
		if im.Status != statusInProgress {
			sum.EndTime = api.NewTimestamp(time.UnixMilli(im.EndMs))
		}
		out.ImportSummaryList = append(out.ImportSummaryList, sum)
	}
	return out, nil
}
