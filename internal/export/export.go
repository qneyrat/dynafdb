package export

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Export statuses, formats, types and views.
const (
	statusInProgress = "IN_PROGRESS"
	statusCompleted  = "COMPLETED"
	statusFailed     = "FAILED"

	formatJSON = "DYNAMODB_JSON"
	formatION  = "ION"
	formatCSV  = "CSV"

	typeFull        = "FULL_EXPORT"
	typeIncremental = "INCREMENTAL_EXPORT"

	viewNew       = "NEW_IMAGE"
	viewNewAndOld = "NEW_AND_OLD_IMAGES"
)

// Export is an export task ('e', id).
type Export struct {
	ID          string `json:"id"`
	Table       string `json:"table"`
	TableID     string `json:"tableId"`
	Status      string `json:"status"`
	Format      string `json:"format"`
	Type        string `json:"type"`
	View        string `json:"view,omitempty"`
	Bucket      string `json:"bucket"`
	Owner       string `json:"owner,omitempty"`
	Prefix      string `json:"prefix,omitempty"`
	SSE         string `json:"sse,omitempty"`
	SSEKey      string `json:"sseKey,omitempty"`
	ClientToken string `json:"clientToken"`
	// ExportMs is the point in time of a full export; FromMs and ToMs the
	// period of an incremental one.
	ExportMs       int64  `json:"exportMs,omitempty"`
	FromMs         int64  `json:"fromMs,omitempty"`
	ToMs           int64  `json:"toMs,omitempty"`
	StartMs        int64  `json:"startMs"`
	EndMs          int64  `json:"endMs,omitempty"`
	ItemCount      int64  `json:"itemCount,omitempty"`
	BilledBytes    int64  `json:"billedBytes,omitempty"`
	FailureCode    string `json:"failureCode,omitempty"`
	FailureMessage string `json:"failureMessage,omitempty"`
	// Images are the backup store images the export reads: the state
	// (full) or the old state and the changes (incremental). Pin holds
	// their cut until the export ends.
	Image    string `json:"image"`
	OldImage string `json:"oldImage,omitempty"`
	Pin      string `json:"pin"`
	// KS is the table's key schema (the images' too).
	KS types.KeySchema `json:"ks"`
}

// fileRecord is one data file written ('ef', id, task, seq).
type fileRecord struct {
	Key   string `json:"key"`
	Items int64  `json:"items"`
	MD5   string `json:"md5"` // base64
	ETag  string `json:"etag"`
}

func (s *Service) exportARN(table, id string) string { return s.cat.TableARN(table) + "/export/" + id }

func (s *Service) manifestDir(e *Export) string {
	return objectKey(e.Prefix, "AWSDynamoDB", e.ID)
}

func (s *Service) describeExport(e *Export) *api.ExportDescription {
	d := &api.ExportDescription{
		ExportArn:    api.Ptr(s.exportARN(e.Table, e.ID)),
		ExportStatus: api.Ptr(api.ExportStatus(e.Status)),
		StartTime:    api.NewTimestamp(time.UnixMilli(e.StartMs)),
		TableArn:     api.Ptr(s.cat.TableARN(e.Table)),
		TableId:      api.Ptr(e.TableID),
		S3Bucket:     api.Ptr(e.Bucket),
		ExportFormat: api.Ptr(api.ExportFormat(e.Format)),
		ExportType:   api.Ptr(api.ExportType(e.Type)),
		ClientToken:  api.Ptr(e.ClientToken),
	}
	if e.Owner != "" {
		d.S3BucketOwner = api.Ptr(e.Owner)
	}
	if e.Prefix != "" {
		d.S3Prefix = api.Ptr(e.Prefix)
	}
	if e.SSE != "" {
		d.S3SseAlgorithm = api.Ptr(api.S3SseAlgorithm(e.SSE))
	}
	if e.SSEKey != "" {
		d.S3SseKmsKeyId = api.Ptr(e.SSEKey)
	}
	if e.Type == typeFull {
		d.ExportTime = api.NewTimestamp(time.UnixMilli(e.ExportMs))
	} else {
		d.IncrementalExportSpecification = &api.IncrementalExportSpecification{
			ExportFromTime: api.NewTimestamp(time.UnixMilli(e.FromMs)),
			ExportToTime:   api.NewTimestamp(time.UnixMilli(e.ToMs)),
			ExportViewType: api.Ptr(api.ExportViewType(e.View)),
		}
	}
	if e.Status != statusInProgress {
		d.EndTime = api.NewTimestamp(time.UnixMilli(e.EndMs))
	}
	if e.Status == statusCompleted {
		d.ItemCount = api.Ptr(e.ItemCount)
		d.BilledSizeBytes = api.Ptr(e.BilledBytes)
		d.ExportManifest = api.Ptr(objectKey(s.manifestDir(e), "manifest-summary.json"))
	}
	if e.FailureCode != "" {
		d.FailureCode = api.Ptr(e.FailureCode)
	}
	if e.FailureMessage != "" {
		d.FailureMessage = api.Ptr(e.FailureMessage)
	}
	return d
}

// ---- ExportTableToPointInTime.

// ExportTableToPointInTime starts an export of a table with point-in-time
// recovery: a full export of its state at ExportTime (default now), or an
// incremental export of the changes between ExportFromTime and
// ExportToTime. The state is materialized in the backup store by jobs
// (backup.MaterializeTx, ChangesTx), then written to S3 by KindFiles
// tasks and the manifests by KindFinish.
func (s *Service) ExportTableToPointInTime(ctx context.Context, in *api.ExportTableToPointInTimeInput) (*api.ExportTableToPointInTimeOutput, error) {
	ctx = context.WithoutCancel(ctx)
	var v violations
	if in.S3Bucket == nil {
		v.null("s3Bucket")
	} else if n := utf8.RuneCountInString(*in.S3Bucket); n > 255 {
		v.add(*in.S3Bucket, "s3Bucket", "Member must have length less than or equal to 255")
	} else if !bucketPattern.MatchString(*in.S3Bucket) {
		v.add(*in.S3Bucket, "s3Bucket", `Member must satisfy regular expression pattern: ^[a-z0-9A-Z]+[\.\-\w]*[a-z0-9A-Z]+$`)
	}
	if in.TableArn == nil {
		v.null("tableArn")
	} else if n := len(*in.TableArn); n < 1 || n > 1024 {
		v.add(*in.TableArn, "tableArn", "Member must have length less than or equal to 1024")
	}
	if in.ExportFormat != nil {
		v.enum(string(*in.ExportFormat), "exportFormat", []string{formatJSON, formatION})
	}
	if in.ExportType != nil {
		v.enum(string(*in.ExportType), "exportType", []string{typeFull, typeIncremental})
	}
	if in.S3SseAlgorithm != nil {
		v.enum(string(*in.S3SseAlgorithm), "s3SseAlgorithm", []string{"AES256", "KMS"})
	}
	if in.S3Prefix != nil && utf8.RuneCountInString(*in.S3Prefix) > 1024 {
		v.add(*in.S3Prefix, "s3Prefix", "Member must have length less than or equal to 1024")
	}
	if in.S3BucketOwner != nil && !ownerPattern.MatchString(*in.S3BucketOwner) {
		v.add(*in.S3BucketOwner, "s3BucketOwner", "Member must satisfy regular expression pattern: [0-9]{12}")
	}
	if in.ClientToken != nil && !tokenPattern.MatchString(*in.ClientToken) {
		v.add(*in.ClientToken, "clientToken", `Member must satisfy regular expression pattern: ^[^\$]+$`)
	}
	if spec := in.IncrementalExportSpecification; spec != nil && spec.ExportViewType != nil {
		v.enum(string(*spec.ExportViewType), "incrementalExportSpecification.exportViewType", []string{viewNew, viewNewAndOld})
	}
	if err := v.err(); err != nil {
		return nil, err
	}
	if in.FilterSpecification != nil {
		return nil, validation("FilterSpecification is not supported") // not implemented
	}
	table, err := s.tableFromARN(*in.TableArn)
	if err != nil {
		return nil, err
	}
	if err := s.checkBucket(*in.S3Bucket, deref(in.S3Prefix)); err != nil {
		return nil, err
	}
	now := s.cfg.Now()
	e := &Export{Table: table, Status: statusInProgress, Format: formatJSON, Type: typeFull, Bucket: *in.S3Bucket,
		Owner: deref(in.S3BucketOwner), Prefix: deref(in.S3Prefix), SSEKey: deref(in.S3SseKmsKeyId), StartMs: now.UnixMilli()}
	if in.ExportFormat != nil {
		e.Format = string(*in.ExportFormat)
	}
	if in.ExportType != nil {
		e.Type = string(*in.ExportType)
	}
	if in.S3SseAlgorithm != nil {
		e.SSE = string(*in.S3SseAlgorithm)
	}
	var at, from, to *time.Time
	if e.Type == typeFull {
		if in.IncrementalExportSpecification != nil {
			return nil, validation("IncrementalExportSpecification is only valid for an INCREMENTAL_EXPORT") // not verified
		}
		if in.ExportTime != nil {
			t := in.ExportTime.Time
			at = &t
		}
	} else {
		spec := in.IncrementalExportSpecification
		if spec == nil || spec.ExportFromTime == nil || spec.ExportToTime == nil {
			return nil, validation("IncrementalExportSpecification with ExportFromTime and ExportToTime is required for an INCREMENTAL_EXPORT") // not verified
		}
		if in.ExportTime != nil {
			return nil, validation("ExportTime is not valid for an INCREMENTAL_EXPORT") // not verified
		}
		f, t := spec.ExportFromTime.Time, spec.ExportToTime.Time
		if !f.Before(t) {
			return nil, ddbError("InvalidExportTimeException", "ExportFromTime must be before ExportToTime") // not verified
		}
		if d := t.Sub(f); d < s.cfg.MinIncremental || d > s.cfg.MaxIncremental {
			return nil, ddbError("InvalidExportTimeException", fmt.Sprintf("The incremental export period must be between %s and %s", s.cfg.MinIncremental, s.cfg.MaxIncremental)) // not verified
		}
		from, to = &f, &t
		e.View = viewNewAndOld
		if spec.ExportViewType != nil {
			e.View = string(*spec.ExportViewType)
		}
		e.FromMs, e.ToMs = f.UnixMilli(), t.UnixMilli()
	}
	token := deref(in.ClientToken)
	if token == "" {
		token = protocol.NewUUID()
	}
	e.ClientToken = token
	hashIn := *in
	hashIn.ClientToken = nil
	hash := requestHash(hashIn)
	e.ID = newID(now.UnixMilli())
	e.Image, e.Pin = "x-"+e.ID, "export-"+e.ID
	if e.Type == typeIncremental {
		e.Image, e.OldImage = "x-"+e.ID+"-changes", "x-"+e.ID+"-from"
	}

	if prev, err := s.tokenExport(ctx, token, hash, now); err != nil || prev != nil {
		if err != nil {
			return nil, err
		}
		return &api.ExportTableToPointInTimeOutput{ExportDescription: s.describeExport(prev)}, nil
	}

	deadline := time.Now().Add(30 * time.Second)
	for {
		out, err := s.startExport(ctx, e, token, hash, at, from, to)
		if errors.Is(err, backup.ErrCompacting) && time.Now().Before(deadline) {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if err != nil {
			return nil, err
		}
		return &api.ExportTableToPointInTimeOutput{ExportDescription: s.describeExport(out)}, nil
	}
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// exportError maps the backup package's errors to the export's.
func exportError(err error) error {
	var we *backup.WindowError
	if errors.As(err, &we) {
		return ddbError("InvalidExportTimeException", "Invalid export time "+we.At.UTC().Format(time.RFC3339)+
			": it must be between "+we.Earliest.UTC().Format(time.RFC3339)+" and "+we.Latest.UTC().Format(time.RFC3339)) // not verified
	}
	return err
}

// tokenExport returns the export of a client token used with the same
// request in the last 8 hours, or ExportConflictException.
func (s *Service) tokenExport(ctx context.Context, token, hash string, now time.Time) (*Export, error) {
	return fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (*Export, error) {
		tok, err := getJSON[tokenRecord](tr, s.key("et", token))
		if err != nil || tok == nil || now.UnixMilli()-tok.Ms > tokenWindow.Milliseconds() {
			return nil, err
		}
		if tok.Hash != hash {
			return nil, ddbError("ExportConflictException", msgExportConflict)
		}
		return getJSON[Export](tr, s.key("e", tok.ID))
	})
}

func (s *Service) startExport(ctx context.Context, e *Export, token, hash string, at, from, to *time.Time) (*Export, error) {
	var cut, fromCut *backup.Cut
	var err error
	if e.Type == typeFull {
		cut, err = s.bk.PrepareCut(ctx, e.Table, at)
	} else {
		if fromCut, err = s.bk.PrepareCut(ctx, e.Table, from); err == nil {
			cut, err = s.bk.PrepareCut(ctx, e.Table, to)
		}
	}
	if err != nil {
		return nil, exportError(err)
	}
	e.TableID, e.KS = cut.Table.ID, cut.Table.KeySchema
	if e.Type == typeFull {
		e.ExportMs = cut.At.UnixMilli()
	}
	return fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (*Export, error) {
		if cur, err := getJSON[Export](tr, s.key("e", e.ID)); err != nil || cur != nil {
			return cur, err // our own commit, replayed after an unknown result
		}
		tok, err := getJSON[tokenRecord](tr, s.key("et", token))
		if err != nil {
			return nil, err
		}
		if tok != nil && s.cfg.Now().UnixMilli()-tok.Ms <= tokenWindow.Milliseconds() {
			if tok.Hash != hash {
				return nil, ddbError("ExportConflictException", msgExportConflict)
			}
			return getJSON[Export](tr, s.key("e", tok.ID))
		}
		segs := func(image string) ([][2][]byte, error) {
			out := make([][2][]byte, s.cfg.Segments)
			for i := range out {
				b, en, err := s.bk.Store().SegmentRange(image, i, s.cfg.Segments)
				if err != nil {
					return nil, err
				}
				out[i] = [2][]byte{b, en}
			}
			return out, nil
		}
		params, _ := json.Marshal(jobParams{ID: e.ID})
		fail := &backup.Next{Kind: KindFail, Params: params}
		if e.Type == typeFull {
			if err := s.bk.PinTx(tr, cut, e.Pin); err != nil {
				return nil, err
			}
			rs, err := segs(e.Image)
			if err != nil {
				return nil, err
			}
			if err := s.bk.MaterializeTx(tr, cut, e.Image, backup.Next{Kind: KindFiles, Params: params, Ranges: rs, Fail: fail}); err != nil {
				return nil, err
			}
		} else {
			if err := s.bk.PinTx(tr, fromCut, e.Pin); err != nil {
				return nil, err
			}
			join := backup.Next{Kind: KindJoin, Params: params, Fail: fail}
			if err := s.bk.MaterializeTx(tr, fromCut, e.OldImage, join); err != nil {
				return nil, err
			}
			if err := s.bk.ChangesTx(tr, fromCut, cut, e.Image, join); err != nil {
				return nil, err
			}
		}
		if err := putJSON(tr, s.key("e", e.ID), e); err != nil {
			return nil, err
		}
		tr.Set(s.key("eo", e.StartMs, e.ID), nil)
		if err := putJSON(tr, s.key("et", token), tokenRecord{ID: e.ID, Hash: hash, Ms: e.StartMs}); err != nil {
			return nil, err
		}
		return e, nil
	})
}

// ---- Jobs.

// joinStep runs once per materialization of an incremental export; the
// second starts the data files.
func (s *Service) joinStep(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decodeParams(task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	k := s.key("en", p.ID, "j")
	n, err := readInt(tr, k)
	if err != nil {
		return jobs.Step{}, err
	}
	addInt(tr, k, 1)
	if n+1 < 2 {
		return jobs.Step{Done: true}, nil
	}
	e, err := getJSON[Export](tr, s.key("e", p.ID))
	if err != nil || e == nil {
		return jobs.Step{Done: true}, err
	}
	rs := make([][2][]byte, s.cfg.Segments)
	for i := range rs {
		b, en, err := s.bk.Store().SegmentRange(e.Image, i, s.cfg.Segments)
		if err != nil {
			return jobs.Step{}, err
		}
		rs[i] = [2][]byte{b, en}
	}
	return jobs.Step{Done: true}, s.enqueue(tr, KindFiles, jobParams{ID: p.ID}, rs)
}

type filesState struct {
	Seq int `json:"seq"`
}

// filesStep writes one data file: up to FileItems items (FileBytes) of
// the task's segment of the image, read in tr (snapshot: the image does
// not change), compressed, uploaded under a name derived from the export,
// the task and the step number. A step replayed (FDB retry, lost lease)
// rewrites the same object with the same bytes; the file record and the
// counters commit with the progress.
func (s *Service) filesStep(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decodeParams(task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	e, err := getJSON[Export](tr, s.key("e", p.ID))
	if err != nil {
		return jobs.Step{}, err
	}
	if e == nil || e.Status != statusInProgress {
		return jobs.Step{Done: true}, nil
	}
	var st filesState
	if len(task.State) > 0 {
		if err := json.Unmarshal(task.State, &st); err != nil {
			return jobs.Step{}, err
		}
	}
	if task.Index == 0 && st.Seq == 0 && task.Cursor == nil {
		if _, err := s.cfg.Objects.Put(ctx, e.Bucket, objectKey(s.manifestDir(e), "_started"), nil); err != nil {
			return s.failExport(tr, e, err)
		}
	}
	ks := e.KS
	begin := task.Begin
	if task.Cursor != nil {
		begin = task.Cursor
	}
	var buf []byte
	var items, billed int64
	res, err := s.bk.Store().ScanTx(tr.Snapshot(), e.Image, ks, engine.RangeOptions{Begin: begin, End: task.End, Limit: s.cfg.FileItems, MaxBytes: s.cfg.FileBytes, Snapshot: true},
		func(r engine.ItemRecord) (bool, error) {
			if e.Type == typeFull {
				buf, err = appendItemLine(buf, e.Format, r.Item)
				items++
				billed += int64(r.Size)
				return true, err
			}
			key, item, ms, err := backup.DecodeChange(ks, r.Item)
			if err != nil {
				return false, err
			}
			old, err := s.bk.Store().GetTx(tr.Snapshot(), e.OldImage, ks, key)
			if err != nil {
				return false, err
			}
			if old == nil && item == nil {
				return true, nil // inserted and deleted within the period: no output
			}
			if e.View == viewNew {
				old = nil
			}
			buf, err = appendChangeLine(buf, e.Format, key, old, item, ms*1000)
			items++
			billed += int64(types.ItemSize(item) + types.ItemSize(old))
			return true, err
		})
	if err != nil {
		return jobs.Step{}, err
	}
	done := !res.More
	if items > 0 || st.Seq == 0 && done {
		ext := ".json.gz"
		if e.Format == formatION {
			ext = ".ion.gz"
		}
		dataDir := objectKey(s.manifestDir(e), "data")
		if e.Type == typeIncremental {
			dataDir = objectKey(e.Prefix, "AWSDynamoDB", "data") // shared by incremental exports (documented layout)
		}
		key := objectKey(dataDir, fileName(e.ID, task.Index, st.Seq)+ext)
		body, err := gzipBytes(buf)
		if err != nil {
			return jobs.Step{}, err
		}
		etag, err := s.cfg.Objects.Put(ctx, e.Bucket, key, body)
		if err != nil {
			return s.failExport(tr, e, err)
		}
		sum := md5.Sum(body)
		if err := putJSON(tr, s.key("ef", p.ID, int64(task.Index), int64(st.Seq)), fileRecord{Key: key, Items: items, MD5: base64.StdEncoding.EncodeToString(sum[:]), ETag: etag}); err != nil {
			return jobs.Step{}, err
		}
		addInt(tr, s.key("en", p.ID, "c"), items)
		addInt(tr, s.key("en", p.ID, "b"), billed)
		st.Seq++
	}
	state, _ := json.Marshal(st)
	if done {
		return jobs.Step{State: state, Done: true}, nil
	}
	return jobs.Step{Cursor: res.ResumeBegin, State: state}, nil
}

func (s *Service) filesDone(_ context.Context, tr fdb.Transaction, j *jobs.Job) error {
	p, err := decodeParams(j)
	if err != nil {
		return err
	}
	return s.enqueue(tr, KindFinish, p, nil)
}

// finishStep writes manifest-files.json, manifest-summary.json and their
// checksums, and completes the export.
func (s *Service) finishStep(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decodeParams(task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	e, err := getJSON[Export](tr, s.key("e", p.ID))
	if err != nil || e == nil || e.Status != statusInProgress {
		return jobs.Step{Done: true}, err
	}
	b, en := s.dir.Sub("ef", p.ID).FDBRangeKeys()
	kvs, err := fdbx.ReadAll(tr.Snapshot(), b.FDBKey(), en.FDBKey())
	if err != nil {
		return jobs.Step{}, err
	}
	var files bytes.Buffer
	for _, kv := range kvs {
		var f fileRecord
		if err := json.Unmarshal(kv.Value, &f); err != nil {
			return jobs.Step{}, err
		}
		line, _ := json.Marshal(struct {
			ItemCount     int64  `json:"itemCount"`
			MD5Checksum   string `json:"md5Checksum"`
			ETag          string `json:"etag"`
			DataFileS3Key string `json:"dataFileS3Key"`
		}{f.Items, f.MD5, f.ETag, f.Key})
		files.Write(line)
		files.WriteByte('\n')
	}
	items, err := readInt(tr, s.key("en", p.ID, "c"))
	if err != nil {
		return jobs.Step{}, err
	}
	billed, err := readInt(tr, s.key("en", p.ID, "b"))
	if err != nil {
		return jobs.Step{}, err
	}
	end := s.cfg.Now()
	dir := s.manifestDir(e)
	filesKey := objectKey(dir, "manifest-files.json")
	summary := map[string]any{
		"version":            "2020-06-30",
		"exportArn":          s.exportARN(e.Table, e.ID),
		"startTime":          isoTime(e.StartMs),
		"endTime":            isoTime(end.UnixMilli()),
		"tableArn":           s.cat.TableARN(e.Table),
		"tableId":            e.TableID,
		"s3Bucket":           e.Bucket,
		"s3Prefix":           nullable(e.Prefix),
		"s3SseAlgorithm":     nullable(e.SSE),
		"s3SseKmsKeyId":      nullable(e.SSEKey),
		"manifestFilesS3Key": filesKey,
		"billedSizeBytes":    billed,
		"itemCount":          items,
		"outputFormat":       e.Format,
	}
	if e.Type == typeFull {
		summary["exportTime"] = isoTime(e.ExportMs)
	} else {
		summary["version"] = "2023-08-01"
		summary["exportFromTime"] = isoTime(e.FromMs)
		summary["exportToTime"] = isoTime(e.ToMs)
		summary["outputView"] = e.View
		summary["exportType"] = typeIncremental
	}
	sumJSON, err := json.Marshal(summary)
	if err != nil {
		return jobs.Step{}, err
	}
	for _, o := range []struct {
		name string
		body []byte
	}{{"manifest-files.json", files.Bytes()}, {"manifest-summary.json", sumJSON}} {
		if _, err := s.cfg.Objects.Put(ctx, e.Bucket, objectKey(dir, o.name), o.body); err != nil {
			return s.failExport(tr, e, err)
		}
		h := md5.Sum(o.body)
		chk := strings.TrimSuffix(o.name, ".json") + ".checksum"
		if _, err := s.cfg.Objects.Put(ctx, e.Bucket, objectKey(dir, chk), []byte(hex.EncodeToString(h[:]))); err != nil {
			return s.failExport(tr, e, err)
		}
	}
	e.Status, e.EndMs, e.ItemCount, e.BilledBytes = statusCompleted, end.UnixMilli(), items, billed
	if err := s.releaseExport(tr, e); err != nil {
		return jobs.Step{}, err
	}
	return jobs.Step{Done: true}, putJSON(tr, s.key("e", e.ID), e)
}

// failExport ends an export FAILED after a permanent S3 error (missing
// bucket, refused access); other errors fail the step, which the job
// framework retries (the OnFail hook ends the export after the last one).
func (s *Service) failExport(tr fdb.Transaction, e *Export, cause error) (jobs.Step, error) {
	var oe *ObjectError
	if errors.As(cause, &oe) && !oe.Permanent() {
		return jobs.Step{}, cause
	}
	return jobs.Step{Done: true}, s.markExportFailed(tr, e, cause)
}

func (s *Service) markExportFailed(tr fdb.Transaction, e *Export, cause error) error {
	e.Status, e.EndMs = statusFailed, s.cfg.Now().UnixMilli()
	e.FailureCode, e.FailureMessage = failureCode(cause), cause.Error()
	if err := s.releaseExport(tr, e); err != nil {
		return err
	}
	return putJSON(tr, s.key("e", e.ID), e)
}

// endExport ends an export FAILED (OnFail hooks, KindFail): its cut
// unpinned, its images dropped.
func (s *Service) endExport(tr fdb.Transaction, id string, cause error) error {
	e, err := getJSON[Export](tr, s.key("e", id))
	if err != nil || e == nil || e.Status != statusInProgress {
		return err
	}
	return s.markExportFailed(tr, e, cause)
}

// releaseExport unpins the export's cut and drops its images.
func (s *Service) releaseExport(tr fdb.Transaction, e *Export) error {
	if err := s.bk.UnpinTx(tr, e.TableID, e.Pin); err != nil {
		return err
	}
	s.bk.Store().DropTx(tr, e.Image)
	if e.OldImage != "" {
		s.bk.Store().DropTx(tr, e.OldImage)
	}
	return nil
}

func isoTime(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z") }

func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// ---- DescribeExport, ListExports.

// DescribeExport describes an export by its ARN.
func (s *Service) DescribeExport(ctx context.Context, in *api.DescribeExportInput) (*api.DescribeExportOutput, error) {
	if in.ExportArn == nil {
		return nil, validation("1 validation error detected: Value null at 'exportArn' failed to satisfy constraint: Member must not be null")
	}
	arn := *in.ExportArn
	if n := len(arn); n < 37 || n > 1024 {
		var v violations
		if n < 37 {
			v.add(arn, "exportArn", "Member must have length greater than or equal to 37")
		} else {
			v.add(arn, "exportArn", "Member must have length less than or equal to 1024")
		}
		return nil, v.err()
	}
	table, id, ok := parseResourceARN(arn, "export")
	notFound := ddbError("ExportNotFoundException", "Export not found: "+arn) // not verified
	if !ok {
		return nil, notFound
	}
	e, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (*Export, error) { return getJSON[Export](tr, s.key("e", id)) })
	if err != nil {
		return nil, err
	}
	if e == nil || e.Table != table || s.exportARN(e.Table, e.ID) != arn {
		return nil, notFound
	}
	return &api.DescribeExportOutput{ExportDescription: s.describeExport(e)}, nil
}

// ListExports lists exports, newest first (the API reference says reverse
// alphanumeric order of ExportArn), optionally of one table.
func (s *Service) ListExports(ctx context.Context, in *api.ListExportsInput) (*api.ListExportsOutput, error) {
	limit := 25
	var v violations
	if in.MaxResults != nil {
		if *in.MaxResults < 1 {
			v.add(fmt.Sprint(*in.MaxResults), "maxResults", "Member must have value greater than or equal to 1")
		} else if *in.MaxResults > 25 {
			v.add(fmt.Sprint(*in.MaxResults), "maxResults", "Member must have value less than or equal to 25")
		} else {
			limit = int(*in.MaxResults)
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
	vals, next, err := s.page(ctx, "eo", "e", in.NextToken, limit, func(v []byte) bool {
		var e Export
		return json.Unmarshal(v, &e) == nil && (table == "" || e.Table == table)
	})
	if err != nil {
		return nil, err
	}
	out := &api.ListExportsOutput{ExportSummaries: []api.ExportSummary{}}
	for _, v := range vals {
		var e Export
		if err := json.Unmarshal(v, &e); err != nil {
			return nil, err
		}
		out.ExportSummaries = append(out.ExportSummaries, api.ExportSummary{ExportArn: api.Ptr(s.exportARN(e.Table, e.ID)),
			ExportStatus: api.Ptr(api.ExportStatus(e.Status)), ExportType: api.Ptr(api.ExportType(e.Type))})
	}
	out.NextToken = next
	return out, nil
}

// page walks the listing index tag newest first after the token and
// returns up to limit record values (under recTag) that keep accepts, and
// the token of the next page when more entries follow.
func (s *Service) page(ctx context.Context, tag, recTag string, token *string, limit int, keep func(v []byte) bool) ([][]byte, *string, error) {
	sub := s.dir.Sub(tag)
	begin, end := sub.FDBRangeKeys()
	stop := end.FDBKey()
	if token != nil {
		ms, id, ok := parseToken(*token)
		if !ok {
			return nil, nil, validation("Invalid NextToken") // not verified
		}
		stop = s.key(tag, ms, id)
	}
	type res struct {
		vals [][]byte
		next *string
	}
	r, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (res, error) {
		var out res
		it := tr.Snapshot().GetRange(fdb.KeyRange{Begin: begin, End: stop}, fdb.RangeOptions{Mode: fdb.StreamingModeIterator, Reverse: true}).Iterator()
		var lastMs int64
		var lastID string
		for it.Advance() {
			kv, err := it.Get()
			if err != nil {
				return res{}, err
			}
			tu, err := sub.Unpack(kv.Key)
			if err != nil || len(tu) != 2 {
				continue
			}
			if len(out.vals) == limit {
				t := pageToken(lastMs, lastID)
				out.next = &t
				return out, nil
			}
			ms, _ := tu[0].(int64)
			id, _ := tu[1].(string)
			v, err := tr.Snapshot().Get(s.key(recTag, id)).Get()
			if err != nil {
				return res{}, err
			}
			if v == nil || !keep(v) {
				continue
			}
			out.vals = append(out.vals, v)
			lastMs, lastID = ms, id
		}
		return out, nil
	})
	return r.vals, r.next, err
}
