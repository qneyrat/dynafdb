package backup

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// Backup statuses (api.BackupStatus).
const (
	StatusCreating  = "CREATING"
	StatusAvailable = "AVAILABLE"
	StatusDeleted   = "DELETED"
)

// Backup is the metadata of an on-demand backup.
type Backup struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Status    string `json:"status"`
	Type      string `json:"type"` // USER
	CreatedMs int64  `json:"createdMs"`
	// Source is the table's descriptor when the backup was requested
	// (CreateBackup), with its item count and size then.
	Source      *catalog.Table `json:"source"`
	SourceItems int64          `json:"sourceItems"`
	SourceSize  int64          `json:"sourceSize"`
	// Items and Size are the backup's own figures, set when it becomes
	// AVAILABLE (BackupSizeBytes).
	Items int64 `json:"items"`
	Size  int64 `json:"size"`
	// Restoring lists the tables being restored from this backup (name and
	// ID): DeleteBackup and another restore are refused meanwhile.
	Restoring []TableRef `json:"restoring,omitempty"`
	Error     string     `json:"error,omitempty"`
	// Job is the job building a CREATING backup (the copy, then the undo):
	// when it ends FAILED or ABORTED, or is deleted, the maintenance job
	// marks the backup DELETED (failure.go). Empty for backups created
	// before it was recorded.
	Job string `json:"job,omitempty"`
}

// TableRef names a table by name and ID.
type TableRef struct {
	Name string `json:"name"`
	ID   string `json:"id"`
}

// image returns the image ID of the backup's items.
func (b *Backup) image() string { return "b-" + b.ID }

// newBackupID returns "<14-digit creation ms>-<8 hex>", the form of
// DynamoDB backup IDs (01700000000000-abcdef12).
func newBackupID(createdMs int64) string {
	var r [4]byte
	_, _ = rand.Read(r[:])
	return fmt.Sprintf("%014d-%08x", createdMs, binary.BigEndian.Uint32(r[:]))
}

// newBaseName returns the image ID of a new PITR base, "p-<table ID>-<read
// version>", rv being the read version of the transaction that enables
// PITR or restarts a failed base copy (failure.go). It is distinct for every
// enable and restart, also when a disable dropped the state: both read the
// PITR state with a conflict, so each reads after the commit that wrote or
// dropped the previous state (read versions only grow along that chain). A
// base copy job of an earlier enable or copy, still running, never matches
// the current base (its steps and OnComplete check PITR.Base). Bases named
// by earlier versions ("p-<table ID>-<seq>") never match a new name either.
func newBaseName(tableID string, rv int64) string {
	return fmt.Sprintf("p-%s-%d", tableID, rv)
}

var backupIDPattern = regexp.MustCompile(`^[0-9]{14}-[0-9a-fA-F]{8}$`)

// PITR is the point-in-time recovery state of a table ('p', tableID).
type PITR struct {
	TableName string `json:"tableName"`
	TableID   string `json:"tableId"`
	Enabled   bool   `json:"enabled"`
	Days      int32  `json:"days"`
	// EnabledMs is when recovery was enabled.
	EnabledMs int64 `json:"enabledMs"`
	// Base is the image the journal is replayed onto. It is fuzzy (copied
	// over several versions, all after the journal started) until its copy
	// ends (BaseReady, end versionstamp at ('pe', tableID)), and exact at
	// BaseVS after a compaction. Its name is unique per enable.
	Base      string `json:"base"`
	BaseReady bool   `json:"baseReady"`
	// LogStart bounds the journal of this PITR period: records before it
	// were left by an earlier period (an on-demand backup, a move, an
	// earlier enable) and are never replayed. Zero in states written
	// before it was recorded (the whole journal).
	LogStart keys.Versionstamp `json:"logStart"`
	// BaseMs is the earliest restorable time: when the base copy ended,
	// then the time a compaction rolled the base forward to.
	BaseMs int64 `json:"baseMs"`
	// Compacting is set while a compaction folds the journal before
	// CompactVS into the base (CompactMs is that point's time).
	Compacting bool              `json:"compacting,omitempty"`
	CompactVS  keys.Versionstamp `json:"compactVS"`
	CompactMs  int64             `json:"compactMs,omitempty"`
	// CompactJob is the compaction's job (failure.go ends a compaction
	// whose job failed).
	CompactJob string `json:"compactJob,omitempty"`
	// Pins are the cut points of restores reading the base and the
	// journal: no compaction while any is set.
	Pins map[string]keys.Versionstamp `json:"pins,omitempty"`
	// Waiting are restores accepted during a compaction, started when it
	// ends (their job parameters).
	Waiting []json.RawMessage `json:"waiting,omitempty"`
	// BaseJob is the job copying the base while it is not ready: when it
	// ends FAILED or ABORTED, or is deleted, the maintenance job starts a
	// new copy into a new base (failure.go). Empty for states enabled by
	// a version without it, or rewritten by one (no failure path).
	BaseJob string `json:"baseJob,omitempty"`
	// BaseRestarts counts the copies the maintenance job restarted since
	// the enable (failure.go), BaseRetryMs is the earliest time of the
	// next restart (backoff) and BaseError why the last copy failed (the
	// restores' PointInTimeRecoveryUnavailableException says it). All
	// three are cleared when a copy ends. A version without them ignores
	// them (it restarts no copy) and drops them when it rewrites the
	// state: the backoff then starts again from its first step.
	BaseRestarts int    `json:"baseRestarts,omitempty"`
	BaseRetryMs  int64  `json:"baseRetryMs,omitempty"`
	BaseError    string `json:"baseError,omitempty"`
}

// Ext is the backup state kept in the table descriptor, Ext["backup"]:
// every item write reads the descriptor (with a conflict on it), so the
// journal hook needs no extra read, and a write racing with a change of
// this state retries with the new one.
type Ext struct {
	// PITR keeps the journal on (point-in-time recovery enabled).
	PITR bool `json:"pitr,omitempty"`
	// Captures are the on-demand backups being taken: the journal is on and
	// records old images too.
	Captures []string `json:"captures,omitempty"`
	// Moves are the moves of the table to another cell in progress
	// (package migrate): the journal is on, new images only (migrate.go).
	Moves []string `json:"moves,omitempty"`
}

// ExtName is the key of Ext in catalog.Table.Ext.
const ExtName = "backup"

func readExt(t *catalog.Table) (Ext, error) {
	var e Ext
	_, err := t.GetExt(ExtName, &e)
	return e, err
}

func (e Ext) logging() bool   { return e.PITR || len(e.Captures) > 0 || len(e.Moves) > 0 }
func (e Ext) oldImages() bool { return len(e.Captures) > 0 }

// ---- Restore state kept in the target's descriptor, Ext["backup.restore"].

// RestoreExt is the state of a table being restored (status CREATING).
type RestoreExt struct {
	SourceBackupArn string `json:"sourceBackupArn,omitempty"`
	SourceTableArn  string `json:"sourceTableArn,omitempty"`
	RestoreMs       int64  `json:"restoreMs"`
	// SSE is SSESpecificationOverride, kept for SSEDescription (accepted,
	// not applied: decision D12).
	SSE *SSE `json:"sse,omitempty"`
}

// SSE is the server-side encryption setting shown by DescribeTable.
type SSE struct {
	Type      string `json:"type"`
	KMSKeyArn string `json:"kmsKeyArn,omitempty"`
}

// RestoreExtName is the key of RestoreExt in catalog.Table.Ext; SSEExtName
// that of the SSE setting of a table restored by an earlier version.
const (
	RestoreExtName = "backup.restore"
	SSEExtName     = "backup.sse"
)

// ---- ARNs.

// BackupARN is <table ARN>/backup/<ID>.
func BackupARN(cat *catalog.Catalog, tableName, id string) string {
	return cat.TableARN(tableName) + "/backup/" + id
}

// arnFault is how a BackupArn is refused.
type arnFault int

const (
	arnOK       arnFault = iota
	arnInvalid           // "Invalid Backup ARN"
	arnNotValid          // "Invalid Request: BackupArn is not valid"
	arnAccount           // another account: AccessDeniedException
)

// parseBackupARN splits arn:aws:dynamodb:<region>:<account>:table/<name>/backup/<id>,
// in the order the service checks (measured by ExtendDB): the ARN's fields
// ("Invalid Backup ARN"), the account (AccessDeniedException), the
// resource ("Invalid Backup ARN"), the backup
// ID as sent, line terminator included, of fewer than 3 UTF-16 units or
// with a wildcard ("Invalid Backup ARN"), then the partition, service,
// region and ID pattern ("Invalid Request: BackupArn is not valid"). One
// trailing line terminator is ignored for the lookup, as the service does.
func parseBackupARN(arn, account string) (table, id string, fault arnFault) {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[0] != "arn" || parts[1] == "" || parts[2] == "" || len(arn) > 1024 {
		return "", "", arnInvalid
	}
	if parts[4] != account { // another account, an S3 ARN (measured)
		return "", "", arnAccount
	}
	res := parts[5]
	i := strings.LastIndex(res, "/backup/")
	if !strings.HasPrefix(res, "table/") || i < 0 {
		return "", "", arnInvalid
	}
	table, id = res[len("table/"):i], res[i+len("/backup/"):]
	if !strings.ContainsAny(table, "/ ") && !namePattern.MatchString(table) { // U+0000 (measured)
		return "", "", arnInvalid
	}
	if utf16Len(id) < 3 || strings.ContainsAny(id, "*?") {
		return "", "", arnInvalid
	}
	for _, t := range []string{"\r\n", "\n", "\r", "\u0085", "\u2028", "\u2029"} {
		if strings.HasSuffix(id, t) {
			id = strings.TrimSuffix(id, t)
			break
		}
	}
	if parts[1] != "aws" || parts[2] != "dynamodb" || !backupIDPattern.MatchString(id) || strings.ContainsAny(parts[3], "/ ") || strings.ContainsAny(table, "/ ") {
		return "", "", arnNotValid
	}
	return table, id, arnOK
}

// readBackup reads a backup's metadata (nil when absent).
func (s *Service) readBackup(tr fdb.ReadTransaction, id string) (*Backup, error) {
	v, err := tr.Get(s.l.metaKey(id)).Get()
	if err != nil || v == nil {
		return nil, err
	}
	var b Backup
	if err := json.Unmarshal(v, &b); err != nil {
		return nil, fmt.Errorf("backup: metadata of %s: %w", id, err)
	}
	return &b, nil
}

func (s *Service) writeBackup(tr fdb.Transaction, b *Backup) error {
	v, err := json.Marshal(b)
	if err != nil {
		return err
	}
	tr.Set(s.l.metaKey(b.ID), v)
	return nil
}

// readPITR reads a table's PITR state (nil when absent).
func (s *Service) readPITR(tr fdb.ReadTransaction, tableID string) (*PITR, error) {
	v, err := tr.Get(s.l.pitrKey(tableID)).Get()
	if err != nil || v == nil {
		return nil, err
	}
	var p PITR
	if err := json.Unmarshal(v, &p); err != nil {
		return nil, fmt.Errorf("backup: PITR state of %s: %w", tableID, err)
	}
	return &p, nil
}

func (s *Service) writePITR(tr fdb.Transaction, p *PITR) error {
	v, err := json.Marshal(p)
	if err != nil {
		return err
	}
	tr.Set(s.l.pitrKey(p.TableID), v)
	return nil
}
