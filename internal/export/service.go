package export

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/subspace"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Defaults of Config.
const (
	DefaultFileItems      = 10000
	DefaultFileBytes      = 4 << 20
	DefaultSegments       = 16
	DefaultImportRows     = 500
	DefaultImportBytes    = 2 << 20
	DefaultMinIncremental = 15 * time.Minute
	DefaultMaxIncremental = 24 * time.Hour
	DefaultMaxObjects     = 50000
)

// Config configures exports and imports. Zero values take the defaults.
type Config struct {
	// Objects is the object store; nil: S3 with the S3 settings (the client
	// is built on first use).
	Objects ObjectStore
	S3      S3Config
	// Now is the clock (default time.Now).
	Now func() time.Time
	// FileItems and FileBytes bound one data file of an export (one job
	// step: it must be read, compressed and uploaded well within 5 s).
	FileItems, FileBytes int
	// Segments is the number of export tasks (ranges of the hashed item
	// space, written in parallel by the workers).
	Segments int
	// ImportRows and ImportBytes bound the rows one import step writes.
	ImportRows, ImportBytes int
	// MinIncremental and MaxIncremental bound the period of an incremental
	// export (15 minutes and 24 hours, from memory, not checked; lower the
	// minimum only for tests).
	MinIncremental, MaxIncremental time.Duration
	// MaxObjects is the largest number of source objects of an import.
	MaxObjects int
	// Buckets, when set, are the only places exports write to and imports
	// read from: S3 is reached with the server's own credentials, so a
	// client naming a bucket would otherwise use them on any bucket they
	// open. nil allows every bucket, an empty policy none.
	Buckets *BucketPolicy
}

// Service implements ExportTableToPointInTime, DescribeExport,
// ListExports, ImportTable, DescribeImport and ListImports (doc.go).
type Service struct {
	eng   *engine.Engine
	cat   *catalog.Catalog
	db    *fdbx.DB
	bk    *backup.Service
	cfg   Config
	dir   subspace.Subspace
	files *fileCache
}

// New opens the export service of the engine's cell. bk reads consistent
// table states (point-in-time recovery).
func New(ctx context.Context, eng *engine.Engine, bk *backup.Service, cfg Config) (*Service, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Objects == nil {
		cfg.Objects = NewS3(cfg.S3)
	}
	def := func(v *int, d int) {
		if *v <= 0 {
			*v = d
		}
	}
	def(&cfg.FileItems, DefaultFileItems)
	def(&cfg.FileBytes, DefaultFileBytes)
	def(&cfg.Segments, DefaultSegments)
	def(&cfg.ImportRows, DefaultImportRows)
	def(&cfg.ImportBytes, DefaultImportBytes)
	def(&cfg.MaxObjects, DefaultMaxObjects)
	if cfg.MinIncremental < 0 {
		cfg.MinIncremental = 0
	} else if cfg.MinIncremental == 0 {
		cfg.MinIncremental = DefaultMinIncremental
	}
	if cfg.MaxIncremental <= 0 {
		cfg.MaxIncremental = DefaultMaxIncremental
	}
	dir, err := eng.DB.Dir(ctx, "exports")
	if err != nil {
		return nil, err
	}
	return &Service{eng: eng, cat: eng.Catalog, db: eng.DB, bk: bk, cfg: cfg, dir: dir, files: newFileCache(64)}, nil
}

// Config returns the effective configuration.
func (s *Service) Config() Config { return s.cfg }

// Register adds the job handlers to reg. Every kind has an OnFail hook:
// when the job framework gives up on a job (a task failed maxFailures
// times in a row: a handler error, an FDB error, a spent retry budget, a
// commit-time error), the export or import ends FAILED in the transaction
// that fails the job, so that nothing stays IN_PROGRESS with a pinned cut
// or a CREATING table. A materialization job that fails (package backup)
// enqueues KindFail (backup.Next.Fail), which does the same.
func (s *Service) Register(reg *jobs.Registry) {
	reg.Register(KindJoin, jobs.Handler{Step: s.joinStep, OnFail: s.onFail(s.endExport)})
	reg.Register(KindFiles, jobs.Handler{Step: s.filesStep, OnComplete: s.filesDone, OnFail: s.onFail(s.endExport), MaxFailures: maxFailures})
	reg.Register(KindFinish, jobs.Handler{Step: s.finishStep, OnFail: s.onFail(s.endExport), MaxFailures: maxFailures})
	reg.Register(KindFail, jobs.Handler{Step: s.failStep, OnFail: s.onFail(s.endExport), MaxFailures: maxFailures})
	reg.Register(KindList, jobs.Handler{Step: s.listStep, OnComplete: s.listDone, OnFail: s.onFail(s.endImport), MaxFailures: maxFailures})
	reg.Register(KindLoad, jobs.Handler{Step: s.loadStep, OnComplete: s.loadDone, OnFail: s.onFail(s.endImport), MaxFailures: maxFailures})
}

// maxFailures is the number of failed steps of a task in a row (S3
// unreachable, transient errors) after which the job framework fails the
// job.
const maxFailures = 20

// onFail is the OnFail hook of a job kind: end finishes the export or
// import of the job FAILED with the job's last error (nothing when it
// already ended).
func (s *Service) onFail(end func(tr fdb.Transaction, id string, cause error) error) func(context.Context, fdb.Transaction, *jobs.Job, error) error {
	return func(_ context.Context, tr fdb.Transaction, j *jobs.Job, cause error) error {
		p, err := decodeParams(j)
		if err != nil {
			return err
		}
		return end(tr, p.ID, cause)
	}
}

// errMaterialize is the cause of an export whose materialization job (the
// base copy or the journal replay of its cut, package backup) failed; its
// error is that job's (dynafdbctl jobs list).
var errMaterialize = errors.New("export: the job materializing the table state failed")

// failStep ends the export of a failed materialization (KindFail).
func (s *Service) failStep(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decodeParams(task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	return jobs.Step{Done: true}, s.endExport(tr, p.ID, errMaterialize)
}

// failureCode names the cause of a failed export or import: "S3" + the S3
// error code, else UnknownError (ours, not verified).
func failureCode(cause error) string {
	var oe *ObjectError
	if errors.As(cause, &oe) && oe.Code != "" {
		return "S3" + oe.Code
	}
	return "UnknownError"
}

// Job kinds.
const (
	// KindJoin counts the materializations of an incremental export that
	// ended and starts KindFiles after the last one (params: jobParams).
	KindJoin = "export.join"
	// KindFiles writes the data files of an export, one task per segment
	// of the image (params: jobParams).
	KindFiles = "export.files"
	// KindFinish writes the manifests and completes an export (params:
	// jobParams).
	KindFinish = "export.finish"
	// KindFail ends an export FAILED after a job materializing its cut
	// failed (params: jobParams).
	KindFail = "export.fail"
	// KindList lists the source objects of an import (params: jobParams).
	KindList = "import.list"
	// KindLoad imports the source objects, one task per object (params:
	// jobParams).
	KindLoad = "import.load"
)

type jobParams struct {
	ID string `json:"id"`
}

func (s *Service) enqueue(tr fdb.Transaction, kind string, params any, ranges [][2][]byte) error {
	if s.cat.Jobs == nil {
		return fmt.Errorf("export: no job queue (catalog.Jobs)")
	}
	_, err := s.cat.Jobs.EnqueueTx(tr, kind, params, ranges)
	return err
}

func decodeParams(j *jobs.Job) (jobParams, error) {
	var p jobParams
	if err := json.Unmarshal(j.Params, &p); err != nil {
		return p, fmt.Errorf("export: job %s params: %w", j.ID, err)
	}
	return p, nil
}

// ---- Layout of the cell's "exports" directory:
//
//	('e', id)                 export (Export, JSON)
//	('eo', createdMs, id)     listing order (ListExports)
//	('et', clientToken)       export of a client token (tokenRecord)
//	('ef', id, task, seq)     data file written (fileRecord)
//	('en', id, 'c'|'b'|'j')   item count, billed bytes, materializations done (atomic adds)
//	('i', id)                 import (Import, JSON)
//	('io', createdMs, id)     listing order (ListImports)
//	('it', clientToken)       import of a client token
//	('if', id, n)             source object n (Object, JSON)
//	('in', id, 'p'|'i'|'e'|'b') processed, imported, errors, processed bytes

func (s *Service) key(t ...tuple.TupleElement) fdb.Key { return s.dir.Pack(tuple.Tuple(t)) }

func addInt(tr fdb.Transaction, k fdb.Key, d int64) {
	if d != 0 {
		fdbx.AddInt64(tr, k, d)
	}
}

func readInt(tr fdb.ReadTransaction, k fdb.Key) (int64, error) {
	v, err := tr.Get(k).Get()
	return fdbx.DecodeInt64(v), err
}

func getJSON[T any](tr fdb.ReadTransaction, k fdb.Key) (*T, error) {
	v, err := tr.Get(k).Get()
	if err != nil || v == nil {
		return nil, err
	}
	var out T
	return &out, json.Unmarshal(v, &out)
}

func putJSON(tr fdb.Transaction, k fdb.Key, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tr.Set(k, b)
	return nil
}

// tokenRecord maps a client token to the request it started: a request
// with the same token and other parameters within 8 hours is a conflict
// (API reference).
type tokenRecord struct {
	ID   string `json:"id"`
	Hash string `json:"hash"`
	Ms   int64  `json:"ms"`
}

const tokenWindow = 8 * time.Hour

// requestHash is the hash of a request without its client token.
func requestHash(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return fmt.Sprintf("%x", h[:16])
}

// newID returns an export or import ID as the service formats them:
// 14 digits of milliseconds, a dash, 8 hexadecimal digits
// ("01695097218000-d6299cbd").
func newID(ms int64) string {
	var r [4]byte
	_, _ = rand.Read(r[:])
	return fmt.Sprintf("%014d-%08x", ms, binary.BigEndian.Uint32(r[:]))
}

var fileNameEnc = base32.NewEncoding("0123456789abcdefghijklmnopqrstuv").WithPadding(base32.NoPadding)

// fileName is the deterministic name of a data file (26 characters of
// [0-9a-v], like the service's "sgad6417s6vss4p7owp0471bcq").
func fileName(parts ...any) string {
	h := sha256.Sum256(fmt.Append(nil, parts...))
	return fileNameEnc.EncodeToString(h[:])[:26]
}

// ---- Errors. DynamoDB Local implements none of these operations
// (UnknownOperationException); names come from the API model, texts from
// the API reference when it gives one, else they are ours. None is
// verified against the service but the account text (measured by
// ExtendDB).

const (
	msgExportConflict = "There was a conflict when writing to the specified S3 bucket."
	msgImportConflict = "There was a conflict when importing from the specified S3 source. This can occur when the current import conflicts with a previous import request that had the same client token."
	// Measured by ExtendDB on DynamoDB for export operations with a table
	// ARN of another account (docs/differences-from-dynamodb.md).
	msgOtherAccount = "This action is only supported by accounts that match the resource owner’s account."
	// The FailureMessage of an import with refused rows (ExtendDB measured
	// FailureCode ItemValidationError and this prefix; the end is the
	// service's pointer to CloudWatch, not verified).
	msgItemValidation = "Some of the items failed validation checks and were not imported. Please check CloudWatch error logs for more details."
)

func ddbError(name, msg string) error {
	return &protocol.Error{Type: protocol.NSDynamoDB + name, Message: msg, Status: http.StatusBadRequest}
}

func validation(msg string) error { return protocol.NewValidationException(msg) }

// violations collects "Value 'v' at 'path' failed to satisfy constraint:
// c" clauses, as the service reports model constraints.
type violations []string

func (v *violations) add(value, path, constraint string) {
	if len(*v) < 10 {
		*v = append(*v, fmt.Sprintf("Value '%s' at '%s' failed to satisfy constraint: %s", value, path, constraint))
	}
}

func (v *violations) null(path string) {
	if len(*v) < 10 {
		*v = append(*v, fmt.Sprintf("Value null at '%s' failed to satisfy constraint: Member must not be null", path))
	}
}

func (v *violations) enum(value, path string, allowed []string) {
	if !slices.Contains(allowed, value) {
		v.add(value, path, "Member must satisfy enum value set: ["+strings.Join(allowed, ", ")+"]")
	}
}

func (v violations) err() error {
	switch len(v) {
	case 0:
		return nil
	case 1:
		return validation("1 validation error detected: " + v[0])
	}
	return validation(fmt.Sprintf("%d validation errors detected: %s", len(v), strings.Join(v, "; ")))
}

// tableFromARN parses arn:aws:dynamodb:<region>:<account>:table/<name>.
func (s *Service) tableFromARN(arn string) (string, error) {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[0] != "arn" || parts[2] != "dynamodb" || !strings.HasPrefix(parts[5], "table/") || strings.Contains(parts[5][len("table/"):], "/") || parts[5] == "table/" {
		return "", validation("Invalid TableArn: " + arn) // not verified
	}
	if parts[4] != s.cat.Config().Account {
		return "", validation(msgOtherAccount)
	}
	if parts[3] != s.cat.Config().Region {
		return "", ddbError("TableNotFoundException", "Table not found: "+parts[5][len("table/"):]) // not verified
	}
	return parts[5][len("table/"):], nil
}

// parseResourceARN returns the ID of <table ARN>/<kind>/<id>.
func parseResourceARN(arn, kind string) (table, id string, ok bool) {
	i := strings.LastIndex(arn, "/"+kind+"/")
	if i < 0 {
		return "", "", false
	}
	head, id := arn[:i], arn[i+len(kind)+2:]
	j := strings.LastIndex(head, ":table/")
	if j < 0 || id == "" || strings.Contains(id, "/") {
		return "", "", false
	}
	return head[j+len(":table/"):], id, true
}

// pageToken encodes a listing position (creation time, ID) as hexadecimal
// digits padded to at least 112, the NextToken pattern of the API
// reference for ListImports (([0-9a-f]{16})+, 112 to 1024 characters).
func pageToken(ms int64, id string) string {
	t := hex.EncodeToString(fmt.Appendf(nil, "%d:%s", ms, id))
	for len(t) < 112 || len(t)%16 != 0 {
		t += "0"
	}
	return t
}

func parseToken(tok string) (int64, string, bool) {
	if len(tok)%2 == 1 {
		return 0, "", false
	}
	b, err := hex.DecodeString(tok)
	if err != nil {
		return 0, "", false
	}
	b = bytes.TrimRight(b, "\x00")
	i := bytes.IndexByte(b, ':')
	if i <= 0 {
		return 0, "", false
	}
	var ms int64
	if _, err := fmt.Sscan(string(b[:i]), &ms); err != nil {
		return 0, "", false
	}
	return ms, string(b[i+1:]), true
}

// objectKey joins an S3 prefix and a key.
func objectKey(prefix string, parts ...string) string {
	p := strings.TrimSuffix(prefix, "/")
	k := strings.Join(parts, "/")
	if p == "" {
		return k
	}
	return p + "/" + k
}
