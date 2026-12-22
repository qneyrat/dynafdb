package migrate

import (
	"encoding/json"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/placement"
	"github.com/qneyrat/dynafdb/internal/streams"
	"github.com/qneyrat/dynafdb/internal/ttl"
	"github.com/qneyrat/dynafdb/internal/types"
)

// refusal is a move that cannot be done (or go on): the move ends FAILED
// with this message, rolled back.
type refusal struct{ msg string }

func (r *refusal) Error() string { return r.msg }

func refuse(format string, args ...any) error { return &refusal{fmt.Sprintf(format, args...)} }

// Messages of refused moves (ours: DynamoDB has no cells).
const (
	MsgNotFound      = "table not found"
	MsgSameCell      = "the table is already in cell %s"
	MsgNotActive     = "the table is %s, not ACTIVE"
	MsgIndexBusy     = "index %s is %s"
	MsgTTLBusy       = "time to live is %s"
	MsgRestoring     = "the table is being restored"
	MsgGlobalTable   = "the table is a global table replica"
	MsgLegacyStream  = "the table's stream records are stored in its own key space (state older than records directories)"
	MsgOtherMove     = "another move of the table is in progress"
	MsgSchemaChanged = "the table's keys, indexes or time to live changed during the move"
	MsgGone          = "the table was deleted or replaced during the move"
	MsgRemnant       = "cell %s holds data of this table that no move explains"
	MsgDirectory     = "the table's placement changed during the move"
)

// movable says why t cannot move now ("" when it can), backups aside
// (backup.MoveStateTx).
func movable(t *catalog.Table) string {
	if t.Status != catalog.StatusActive {
		return fmt.Sprintf(MsgNotActive, t.Status)
	}
	for _, ix := range t.Indexes() {
		if ix.Status != catalog.StatusActive || ix.Backfilling {
			st := ix.Status
			if ix.Backfilling {
				st = "being backfilled"
			}
			return fmt.Sprintf(MsgIndexBusy, ix.Name, st)
		}
	}
	if st := ttl.StateOf(t).Status; st == string(api.TimeToLiveStatusEnabling) || st == string(api.TimeToLiveStatusDisabling) {
		return fmt.Sprintf(MsgTTLBusy, st)
	}
	if t.Ext[backup.RestoreExtName] != nil {
		return MsgRestoring
	}
	if t.Ext["globaltable"] != nil {
		return MsgGlobalTable
	}
	if legacy, err := streams.LegacyRecords(t); err != nil || legacy {
		return MsgLegacyStream
	}
	return ""
}

// schemaOf fingerprints what the copy depends on: the key schema, the
// indexes (keys, numbers, projections) and the TTL attribute.
func schemaOf(t *catalog.Table) string {
	type ix struct {
		Name       string             `json:"n"`
		Num        uint64             `json:"u"`
		Global     bool               `json:"g"`
		KeySchema  types.KeySchema    `json:"k"`
		Multi      *catalog.MultiKey  `json:"m,omitempty"`
		Projection catalog.Projection `json:"p"`
	}
	var s struct {
		KeySchema types.KeySchema `json:"k"`
		Indexes   []ix            `json:"i"`
		TTL       catalog.TTL     `json:"t"`
	}
	s.KeySchema, s.TTL = t.KeySchema, t.TTL
	for _, x := range t.Indexes() {
		s.Indexes = append(s.Indexes, ix{x.Name, x.Num, x.Global, x.KeySchema, x.Multi, x.Projection})
	}
	b, _ := json.Marshal(s)
	return string(b)
}

// copyDesc is the hidden descriptor the copy writes through in the
// target: the source's, at the target prefix, without stream, journal,
// move or placement state (no stream record, no journal record, no
// epoch).
func copyDesc(t *catalog.Table, prefix []byte) *catalog.Table {
	c := t.Clone()
	c.Prefix = prefix
	c.Stream = catalog.Stream{}
	for _, k := range []string{streams.ExtName, backup.ExtName, ExtName, placement.ExtName} {
		delete(c.Ext, k)
	}
	return c
}

// finalDesc is the descriptor the target publishes: the source's at the
// fence, at the target prefix, without move, placement and journal state
// (the guard stamps the new epoch; PITR is enabled again in the target);
// the stream state is then moved (streams.MoveInTx).
func finalDesc(t *catalog.Table, in *Inbound) *catalog.Table {
	c := t.Clone()
	c.Prefix = in.Prefix
	c.Status = catalog.StatusActive
	for _, k := range []string{ExtName, placement.ExtName, backup.ExtName} {
		delete(c.Ext, k)
	}
	return c
}

// extOf reads the move state of a source descriptor.
func extOf(t *catalog.Table) (*Ext, error) {
	var e Ext
	ok, err := t.GetExt(ExtName, &e)
	if err != nil || !ok {
		return nil, err
	}
	return &e, nil
}

// readTable reads the descriptor of name in any status without the cache
// (nil when absent), with a conflict when tr writes.
func readTable(tr fdb.ReadTransaction, cat *catalog.Catalog, name string) (*catalog.Table, error) {
	if w, ok := tr.(fdb.Transaction); ok {
		return cat.ReadForUpdate(w, name)
	}
	return cat.Lookup(tr, name)
}
