package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// ---- CreateBackup.

// tableName returns the table TableName designates, a name or an ARN of
// this deployment. The fault of a plain name joins v.
func (s *Service) tableName(v *violations, name *string) (string, error) {
	if !strings.HasPrefix(*name, "arn:") {
		v.name(*name, "tableName")
		return *name, nil
	}
	return s.cat.BackupTableName(name)
}

// CreateBackup starts an on-demand backup: in one transaction the table's
// journal is turned on with old images (capture), its start versionstamp
// recorded and the copy job enqueued. The backup is the table as it was at
// that commit. The backup ID is chosen before the retry loop, so a commit
// replayed after an unknown result finds its own backup (decision D11).
func (s *Service) CreateBackup(ctx context.Context, in *api.CreateBackupInput) (*api.CreateBackupOutput, error) {
	ctx = context.WithoutCancel(ctx) // runs to its end if the client goes away (measured on DynamoDB for restores)
	if in.TableName == nil {
		return nil, validation(MsgTableNameRequired)
	}
	var v violations
	name, err := s.tableName(&v, in.TableName)
	if err != nil {
		return nil, err
	}
	if in.BackupName == nil {
		v.addNull("backupName")
	} else {
		v.name(*in.BackupName, "backupName")
	}
	if err := v.err(); err != nil {
		return nil, err
	}
	now := s.cfg.Now()
	id := newBackupID(now.UnixMilli())
	b, err := fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (*Backup, error) {
		if cur, err := s.readBackup(tr, id); err != nil || cur != nil {
			return cur, err
		}
		t, err := s.cat.Lookup(tr, name)
		if err != nil {
			return nil, err
		}
		if t == nil || t.Status != catalog.StatusActive && t.Status != catalog.StatusUpdating {
			return nil, tableNotFound(name) // CREATING too (measured)
		}
		items, size, err := s.cat.Stats(tr, t)
		if err != nil {
			return nil, err
		}
		src := t.Clone()
		b := &Backup{ID: id, Name: *in.BackupName, Status: StatusCreating, Type: string(api.BackupTypeUser),
			CreatedMs: now.UnixMilli(), Source: src, SourceItems: items, SourceSize: size}
		if err := s.writeBackup(tr, b); err != nil {
			return nil, err
		}
		tr.Set(s.l.orderKey(b.CreatedMs, id), nil)
		setVersionstamp(tr, s.l.captureKey(t.ID, id))
		segs, err := s.tableSegments(t.Prefix)
		if err != nil {
			return nil, err
		}
		if b.Job, err = s.enqueueID(tr, KindBackupCopy, copyParams{Backup: id, Table: t.Name, TableID: t.ID}, segs); err != nil {
			return nil, err
		}
		if err := s.writeBackup(tr, b); err != nil {
			return nil, err
		}
		_, err = s.cat.MutateTx(tr, t.Name, func(_ fdb.Transaction, nt *catalog.Table) error {
			e, err := readExt(nt)
			if err != nil {
				return err
			}
			e.Captures = append(e.Captures, id)
			return setExt(nt, e)
		})
		return b, err
	})
	if err != nil {
		return nil, err
	}
	return &api.CreateBackupOutput{BackupDetails: s.details(b)}, nil
}

func (s *Service) details(b *Backup) *api.BackupDetails {
	d := &api.BackupDetails{
		BackupArn:              api.Ptr(BackupARN(s.cat, b.Source.Name, b.ID)),
		BackupName:             api.Ptr(b.Name),
		BackupStatus:           api.Ptr(api.BackupStatus(b.Status)),
		BackupType:             api.Ptr(api.BackupType(b.Type)),
		BackupCreationDateTime: api.NewTimestamp(time.UnixMilli(b.CreatedMs)),
	}
	if b.Status != StatusCreating {
		d.BackupSizeBytes = api.Ptr(b.Size)
	}
	return d
}

// describe renders a backup as DescribeBackup does.
func (s *Service) describe(b *Backup) *api.BackupDescription {
	src := b.Source
	td := s.cat.Describe(src, b.SourceItems, b.SourceSize)
	pt := &api.ProvisionedThroughput{ReadCapacityUnits: api.Ptr(src.Billing.Read), WriteCapacityUnits: api.Ptr(src.Billing.Write)}
	out := &api.BackupDescription{
		BackupDetails: s.details(b),
		SourceTableDetails: &api.SourceTableDetails{
			TableName:             api.Ptr(src.Name),
			TableId:               api.Ptr(src.ID),
			TableArn:              td.TableArn,
			TableSizeBytes:        api.Ptr(b.SourceSize),
			ItemCount:             api.Ptr(b.SourceItems),
			KeySchema:             td.KeySchema,
			TableCreationDateTime: api.NewTimestamp(src.CreatedAt),
			ProvisionedThroughput: pt,
			BillingMode:           api.Ptr(api.BillingMode(src.Billing.Mode)),
			OnDemandThroughput:    td.OnDemandThroughput,
		},
	}
	f := &api.SourceTableFeatureDetails{}
	for _, l := range td.LocalSecondaryIndexes {
		f.LocalSecondaryIndexes = append(f.LocalSecondaryIndexes, api.LocalSecondaryIndexInfo{IndexName: l.IndexName, KeySchema: l.KeySchema, Projection: l.Projection})
	}
	for i, g := range td.GlobalSecondaryIndexes {
		ix := src.GSIs[i]
		f.GlobalSecondaryIndexes = append(f.GlobalSecondaryIndexes, api.GlobalSecondaryIndexInfo{
			IndexName: g.IndexName, KeySchema: g.KeySchema, Projection: g.Projection,
			ProvisionedThroughput: &api.ProvisionedThroughput{ReadCapacityUnits: api.Ptr(ix.Read), WriteCapacityUnits: api.Ptr(ix.Write)},
			OnDemandThroughput:    g.OnDemandThroughput,
		})
	}
	if src.Stream.Enabled {
		f.StreamDescription = &api.StreamSpecification{StreamEnabled: api.Ptr(true), StreamViewType: api.Ptr(api.StreamViewType(src.Stream.ViewType))}
	}
	if src.TTL.AttributeName != "" {
		st := api.TimeToLiveStatusDisabled
		if src.TTL.Enabled {
			st = api.TimeToLiveStatusEnabled
		}
		f.TimeToLiveDescription = &api.TimeToLiveDescription{AttributeName: api.Ptr(src.TTL.AttributeName), TimeToLiveStatus: api.Ptr(st)}
	}
	f.SSEDescription = td.SSEDescription
	out.SourceTableFeatureDetails = f
	return out
}

// ---- DescribeBackup, DeleteBackup.

// resolve parses a BackupArn and reads its backup (nil, BackupNotFound).
func (s *Service) resolve(tr fdb.ReadTransaction, arn string) (*Backup, error) {
	table, id, fault := parseBackupARN(arn, s.cat.Config().Account)
	if err := arnError(fault); err != nil {
		return nil, err
	}
	b, err := s.readBackup(tr, id)
	if err != nil {
		return nil, err
	}
	if b == nil || b.Source.Name != table {
		return nil, backupNotFound(arn)
	}
	return b, nil
}

func arnError(f arnFault) error {
	switch f {
	case arnInvalid:
		return validation(MsgInvalidBackupARN)
	case arnNotValid:
		return validation(MsgBackupARNNotValid)
	case arnAccount:
		return protocol.NewAccessDeniedException(MsgAccessDenied)
	}
	return nil
}

// DescribeBackup describes a backup.
func (s *Service) DescribeBackup(ctx context.Context, in *api.DescribeBackupInput) (*api.DescribeBackupOutput, error) {
	if in.BackupArn == nil {
		return nil, validation(MsgInvalidBackupARN)
	}
	b, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (*Backup, error) { return s.resolve(tr, *in.BackupArn) })
	if err != nil {
		return nil, err
	}
	return &api.DescribeBackupOutput{BackupDescription: s.describe(b)}, nil
}

// DeleteBackup deletes a backup (its image is one ClearRange) and answers
// its description with status DELETED (measured). A backup being created
// or restored is BackupInUseException.
func (s *Service) DeleteBackup(ctx context.Context, in *api.DeleteBackupInput) (*api.DeleteBackupOutput, error) {
	ctx = context.WithoutCancel(ctx) // runs to its end if the client goes away (measured on DynamoDB for restores)
	if in.BackupArn == nil {
		return nil, validation(MsgInvalidBackupARN)
	}
	arn := *in.BackupArn
	var deleted *Backup // set once an attempt deleted it (unknown result)
	b, err := fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (*Backup, error) {
		b, err := s.resolve(tr, arn)
		if err != nil {
			if deleted != nil && protocol.IsError(err, "BackupNotFoundException") {
				return deleted, nil
			}
			return nil, err
		}
		switch {
		case b.Status == StatusCreating:
			return nil, backupInUse("Backup is being created: " + arn)
		case len(b.Restoring) > 0:
			return nil, backupInUse("Backup is being used to restore table: " + b.Restoring[0].Name)
		}
		tr.Clear(s.l.metaKey(b.ID))
		tr.Clear(s.l.orderKey(b.CreatedMs, b.ID))
		s.store.DropTx(tr, b.image())
		b.Status = StatusDeleted
		deleted = b
		return b, nil
	})
	if err != nil {
		return nil, err
	}
	return &api.DeleteBackupOutput{BackupDescription: s.describe(b)}, nil
}

// ---- ListBackups.

// ListBackups lists backups oldest first (creation time, then ID),
// filtered by table name, type (USER and ALL list them, SYSTEM and
// AWS_BACKUP nothing) and creation time (lower bound inclusive, upper
// exclusive), Limit per page (1 to 100, default 100).
func (s *Service) ListBackups(ctx context.Context, in *api.ListBackupsInput) (*api.ListBackupsOutput, error) {
	var v violations
	if in.TableName != nil {
		name, err := s.tableName(&v, in.TableName)
		if err != nil {
			return nil, err
		}
		byName := *in
		byName.TableName, in = &name, &byName
	}
	limit := 100
	if in.Limit != nil {
		switch l := *in.Limit; {
		case l < 1:
			v.add(strconv.Itoa(int(l)), "limit", "Member must have value greater than or equal to 1")
		case l > 100:
			v.add(strconv.Itoa(int(l)), "limit", "Member must have value less than or equal to 100")
		default:
			limit = int(l)
		}
	}
	listUser := true
	if in.BackupType != nil {
		switch bt := string(*in.BackupType); bt {
		case "USER", "ALL":
		case "SYSTEM", "AWS_BACKUP":
			listUser = false
		default:
			v.add(bt, "backupType", "Member must satisfy enum value set: [ALL, AWS_BACKUP, USER, SYSTEM]")
		}
	}
	if err := v.err(); err != nil {
		return nil, err
	}
	begin, end := s.l.sub.Sub("c").FDBRangeKeys()
	start := begin.FDBKey()
	if in.ExclusiveStartBackupArn != nil {
		table, id, fault := parseBackupARN(*in.ExclusiveStartBackupArn, s.cat.Config().Account)
		switch fault {
		case arnOK:
		case arnAccount:
			return nil, validation(MsgCursorAccount)
		case arnInvalid:
			return nil, validation(MsgInvalidBackupARN)
		default:
			// Measured: a cursor with whitespace after the backup ID has
			// the cursor's own text; other faults the BackupArn text.
			if r, _ := utf8.DecodeLastRuneInString(*in.ExclusiveStartBackupArn); unicode.IsSpace(r) {
				return nil, validation(MsgCursorBad)
			}
			return nil, validation(MsgBackupARNNotValid)
		}
		if parts := strings.SplitN(*in.ExclusiveStartBackupArn, ":", 6); parts[3] != s.cat.Config().Region {
			return nil, validation(MsgCursorRegion)
		}
		if in.TableName != nil && table != *in.TableName {
			return nil, validation(MsgCursorTable)
		}
		ms, _ := strconv.ParseInt(id[:14], 10, 64)
		start = append(s.l.orderKey(ms, id), 0)
	}
	var lo, hi int64 = 0, 1 << 62
	if in.TimeRangeLowerBound != nil {
		lo = in.TimeRangeLowerBound.UnixMilli()
	}
	if in.TimeRangeUpperBound != nil {
		hi = in.TimeRangeUpperBound.UnixMilli()
	}
	if lo < 0 || hi < 0 {
		return nil, validation("Invalid Request: Time range bounds must not be before the epoch") // not verified
	}
	if lo > hi {
		return nil, validation(MsgTimeRange)
	}
	out := &api.ListBackupsOutput{BackupSummaries: []api.BackupSummary{}}
	if !listUser {
		return out, nil
	}
	for {
		type page struct {
			items []*Backup
			next  fdb.Key
		}
		p, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (page, error) {
			var p page
			kvs, err := tr.GetRange(fdb.KeyRange{Begin: start, End: end}, fdb.RangeOptions{Limit: 200}).GetSliceWithError()
			if err != nil {
				return p, err
			}
			for _, kv := range kvs {
				t, err := s.l.sub.Unpack(kv.Key)
				if err != nil || len(t) != 3 {
					continue
				}
				id, _ := t[2].(string)
				b, err := s.readBackup(tr, id)
				if err != nil {
					return p, err
				}
				if b != nil {
					p.items = append(p.items, b)
				}
			}
			if len(kvs) == 200 {
				p.next = append(kvs[len(kvs)-1].Key, 0)
			}
			return p, nil
		})
		if err != nil {
			return nil, err
		}
		for _, b := range p.items {
			if in.TableName != nil && b.Source.Name != *in.TableName || b.CreatedMs < lo || b.CreatedMs >= hi {
				continue
			}
			if len(out.BackupSummaries) == limit {
				out.LastEvaluatedBackupArn = out.BackupSummaries[limit-1].BackupArn
				return out, nil
			}
			out.BackupSummaries = append(out.BackupSummaries, s.summary(b))
		}
		if p.next == nil {
			return out, nil
		}
		start = p.next
	}
}

func (s *Service) summary(b *Backup) api.BackupSummary {
	d := s.details(b)
	return api.BackupSummary{
		BackupArn: d.BackupArn, BackupName: d.BackupName, BackupStatus: d.BackupStatus, BackupType: d.BackupType,
		BackupCreationDateTime: d.BackupCreationDateTime, BackupSizeBytes: d.BackupSizeBytes,
		TableName: api.Ptr(b.Source.Name), TableId: api.Ptr(b.Source.ID), TableArn: api.Ptr(s.cat.TableARN(b.Source.Name)),
	}
}

// ---- RestoreTableFromBackup.

// RestoreTableFromBackup creates the target table CREATING (its
// RestoreSummary in DescribeTable) and enqueues the copy of the backup's
// image into it; the last step makes it ACTIVE. Indexes are rebuilt by the
// copy (every item goes through engine.Apply); stream, TTL, PITR, tags and
// deletion protection are not restored, as DynamoDB does.
func (s *Service) RestoreTableFromBackup(ctx context.Context, in *api.RestoreTableFromBackupInput) (*api.RestoreTableFromBackupOutput, error) {
	ctx = context.WithoutCancel(ctx) // runs to its end if the client goes away (measured on DynamoDB for restores)
	if in.BackupArn == nil {
		return nil, validation(MsgInvalidBackupARN)
	}
	_, _, fault := parseBackupARN(*in.BackupArn, s.cat.Config().Account)
	if fault == arnInvalid || fault == arnAccount {
		return nil, arnError(fault)
	}
	o := overrides{billing: in.BillingModeOverride, pt: in.ProvisionedThroughputOverride, onDemand: in.OnDemandThroughputOverride,
		gsi: in.GlobalSecondaryIndexOverride, lsi: in.LocalSecondaryIndexOverride, sse: in.SSESpecificationOverride, vectors: in.VectorIndexOverride}
	if err := checkTarget(in.TargetTableName, o); err != nil {
		return nil, err
	}
	if fault != arnOK {
		return nil, arnError(fault)
	}
	if in.BillingModeOverride != nil {
		if bm := string(*in.BillingModeOverride); bm != catalog.BillingProvisioned && bm != catalog.BillingPayPerRequest {
			return nil, validation("1 validation error detected: Value '" + bm + "' at 'billingModeOverride' failed to satisfy constraint: Member must satisfy enum value set: [PROVISIONED, PAY_PER_REQUEST]")
		}
	}
	arn, target := *in.BackupArn, *in.TargetTableName
	now := s.cfg.Now()
	targetID := catalog.NewID()
	t, err := fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (*catalog.Table, error) {
		cur, err := s.cat.Lookup(tr, target)
		if err != nil {
			return nil, err
		}
		if cur != nil && cur.ID == targetID { // our commit, replayed after an unknown result
			return cur, nil
		}
		b, err := s.resolve(tr, arn)
		if err != nil {
			return nil, err
		}
		switch b.Status {
		case StatusCreating:
			return nil, backupInUse("Backup is being created: " + arn)
		case StatusDeleted: // its table was dropped during the copy
			return nil, backupNotFound(arn)
		}
		if err := s.targetFree(cur, target); err != nil {
			return nil, err
		}
		if len(b.Restoring) > 0 {
			return nil, backupInUse("Backup is being used to restore table: " + b.Restoring[0].Name)
		}
		nt, err := s.buildTarget(b.Source, target, o)
		if err != nil {
			return nil, err
		}
		nt.ID, nt.CreatedAt = targetID, now
		re := RestoreExt{SourceBackupArn: BackupARN(s.cat, b.Source.Name, b.ID), SourceTableArn: s.cat.TableARN(b.Source.Name), RestoreMs: b.CreatedMs}
		if err := nt.SetExt(RestoreExtName, re); err != nil {
			return nil, err
		}
		created, err := s.cat.CreateTx(tr, nt)
		if err != nil {
			return nil, err
		}
		b.Restoring = append(b.Restoring, TableRef{Name: target, ID: targetID})
		if err := s.writeBackup(tr, b); err != nil {
			return nil, err
		}
		segs, err := s.imageSegments(b.image())
		if err != nil {
			return nil, err
		}
		p := restoreParams{Target: target, TargetID: targetID, Image: b.image(), KS: b.Source.KeySchema, Backup: b.ID}
		jobID, err := s.enqueueID(tr, KindRestore, p, segs)
		if err != nil {
			return nil, err
		}
		return created, s.trackRestore(tr, p, jobID)
	})
	if err != nil {
		return nil, err
	}
	return &api.RestoreTableFromBackupOutput{TableDescription: s.restoreResponse(t)}, nil
}

// targetFree checks that the target name is free: a table being restored
// is TableInUseException (measured), any other TableAlreadyExistsException.
func (s *Service) targetFree(cur *catalog.Table, target string) error {
	if cur == nil {
		return nil
	}
	if cur.Status == catalog.StatusCreating {
		var re RestoreExt
		if ok, _ := cur.GetExt(RestoreExtName, &re); ok {
			from := re.SourceBackupArn
			if from == "" {
				from = re.SourceTableArn
			}
			return tableInUse(target, from)
		}
	}
	return tableAlreadyExists(target)
}

// restoreResponse is the CREATING description a restore answers: without
// DeletionProtectionEnabled and NumberOfDecreasesToday, and with zero item
// count and size (measured).
func (s *Service) restoreResponse(t *catalog.Table) *api.TableDescription {
	d := s.cat.Describe(t, 0, 0)
	d.DeletionProtectionEnabled = nil
	if d.ProvisionedThroughput != nil {
		d.ProvisionedThroughput.NumberOfDecreasesToday = nil
	}
	return d
}

// DescribeHook adds RestoreSummary to a table being restored (it is gone
// once ACTIVE, measured) and SSEDescription to a table that an earlier
// version restored with SSESpecificationOverride (now catalog.Table.SSE).
func (s *Service) DescribeHook() catalog.DescribeHook {
	return func(t *catalog.Table, d *api.TableDescription) {
		var re RestoreExt
		if ok, _ := t.GetExt(RestoreExtName, &re); ok && t.Status == catalog.StatusCreating {
			// 0 while CREATING (measured; the copy's counters are live).
			d.ItemCount, d.TableSizeBytes = api.Ptr(int64(0)), api.Ptr(int64(0))
			rs := &api.RestoreSummary{SourceTableArn: api.Ptr(re.SourceTableArn), RestoreDateTime: api.NewTimestamp(time.UnixMilli(re.RestoreMs)), RestoreInProgress: api.Ptr(true)}
			if re.SourceBackupArn != "" {
				rs.SourceBackupArn = api.Ptr(re.SourceBackupArn)
			}
			d.RestoreSummary = rs
		}
		var sse SSE
		if ok, _ := t.GetExt(SSEExtName, &sse); ok {
			d.SSEDescription = &api.SSEDescription{Status: api.Ptr(api.SSEStatusEnabled), SSEType: api.Ptr(api.SSEType(sse.Type))}
			if sse.KMSKeyArn != "" {
				d.SSEDescription.KMSMasterKeyArn = api.Ptr(sse.KMSKeyArn)
			}
		}
	}
}

// ---- Continuous backups.

// UpdateContinuousBackups enables or disables point-in-time recovery.
// Enabling turns the journal on (Ext.PITR) and starts the copy of the base
// in the same transaction; the restorable window opens when the copy ends.
// Disabling turns the journal off and drops the base and the journal (once
// no restore reads them).
func (s *Service) UpdateContinuousBackups(ctx context.Context, in *api.UpdateContinuousBackupsInput) (*api.UpdateContinuousBackupsOutput, error) {
	ctx = context.WithoutCancel(ctx) // runs to its end if the client goes away (measured on DynamoDB for restores)
	if in.TableName == nil {
		return nil, validation(MsgTableNameRequired)
	}
	var v violations
	name, err := s.tableName(&v, in.TableName)
	if err != nil {
		return nil, err
	}
	if err := v.err(); err != nil {
		return nil, err
	}
	spec := in.PointInTimeRecoverySpecification
	if spec == nil {
		v.addNull("pointInTimeRecoverySpecification")
		return nil, v.err()
	}
	if d := spec.RecoveryPeriodInDays; d != nil {
		if *d < 1 {
			v.add(strconv.Itoa(int(*d)), "pointInTimeRecoverySpecification.recoveryPeriodInDays", "Member must have value greater than or equal to 1")
		} else if *d > 35 {
			v.add(strconv.Itoa(int(*d)), "pointInTimeRecoverySpecification.recoveryPeriodInDays", "Member must have value less than or equal to 35")
		}
	}
	if spec.PointInTimeRecoveryEnabled == nil {
		v.addNull("pointInTimeRecoverySpecification.pointInTimeRecoveryEnabled")
	}
	if err := v.err(); err != nil {
		return nil, err
	}
	enable := *spec.PointInTimeRecoveryEnabled
	if !enable && spec.RecoveryPeriodInDays != nil {
		return nil, validation(MsgPeriodOnDisable)
	}
	st, err := fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (*PITR, error) {
		t, err := s.cat.Lookup(tr, name)
		if err != nil {
			return nil, err
		}
		if t == nil || t.Status == catalog.StatusDeleting {
			return nil, tableNotFound(name)
		}
		if t.Status == catalog.StatusCreating {
			return nil, continuousBackupsUnavailable(name)
		}
		st, err := s.readPITR(tr, t.ID)
		if err != nil {
			return nil, err
		}
		if enable {
			return s.enableTx(tr, t, st, spec.RecoveryPeriodInDays)
		}
		return s.disableTx(tr, t, st)
	})
	if err != nil {
		return nil, err
	}
	return &api.UpdateContinuousBackupsOutput{ContinuousBackupsDescription: s.continuous(st)}, nil
}

func (s *Service) enableTx(tr fdb.Transaction, t *catalog.Table, st *PITR, days *int32) (*PITR, error) {
	if st != nil && st.Enabled {
		if days != nil && *days != st.Days {
			st.Days = *days
			return st, s.writePITR(tr, st)
		}
		return st, nil
	}
	if st != nil { // disabled, not cleaned up yet
		if len(st.Pins) > 0 || st.Compacting {
			return nil, continuousBackupsUnavailable(t.Name)
		}
		s.store.DropTx(tr, st.Base)
	}
	d := int32(35)
	if days != nil {
		d = *days
	}
	// The read version names the base (unique per enable: a disable may
	// drop the state, and a job of an earlier base must not take the new
	// one for its own) and bounds the journal: the descriptor is read with
	// a conflict, so the journal was neither turned on nor off between it
	// and this commit, and every record from LogStart on belongs to one
	// period that continues into this one. Records left before by an
	// on-demand backup, a move or an earlier PITR period are older.
	rv, err := tr.GetReadVersion().Get()
	if err != nil {
		return nil, err
	}
	st = &PITR{TableName: t.Name, TableID: t.ID, Enabled: true, Days: d, EnabledMs: s.nowMs(),
		Base: newBaseName(t.ID, rv), LogStart: versionVS(rv)}
	tr.Clear(s.l.baseEndKey(t.ID))
	segs, err := s.tableSegments(t.Prefix)
	if err != nil {
		return nil, err
	}
	// The copy's job is recorded: when it fails, the maintenance job
	// starts a new copy (failure.go, maybeRestartBase).
	if st.BaseJob, err = s.enqueueID(tr, KindBaseCopy, copyParams{Table: t.Name, TableID: t.ID, Base: st.Base}, segs); err != nil {
		return nil, err
	}
	if err := s.writePITR(tr, st); err != nil {
		return nil, err
	}
	_, err = s.cat.MutateTx(tr, t.Name, func(_ fdb.Transaction, nt *catalog.Table) error {
		e, err := readExt(nt)
		if err != nil {
			return err
		}
		e.PITR = true
		return setExt(nt, e)
	})
	return st, err
}

func (s *Service) disableTx(tr fdb.Transaction, t *catalog.Table, st *PITR) (*PITR, error) {
	if st == nil || !st.Enabled {
		return st, nil
	}
	st.Enabled = false
	if len(st.Pins) == 0 && !st.Compacting {
		if err := s.dropPITR(tr, t.ID, st); err != nil {
			return nil, err
		}
	} else if err := s.writePITR(tr, st); err != nil {
		return nil, err
	}
	_, err := s.cat.MutateTx(tr, t.Name, func(_ fdb.Transaction, nt *catalog.Table) error {
		e, err := readExt(nt)
		if err != nil {
			return err
		}
		e.PITR = false
		return setExt(nt, e)
	})
	return st, err
}

// dropPITR removes a table's PITR state, base and journal. The journal is
// kept while an on-demand backup of the table needs it (a capture start
// key exists: also for a DELETING table kept by the drop guard); the
// maintenance job clears it afterwards.
func (s *Service) dropPITR(tr fdb.Transaction, tableID string, st *PITR) error {
	s.store.DropTx(tr, st.Base)
	tr.Clear(s.l.pitrKey(tableID))
	tr.Clear(s.l.baseEndKey(tableID))
	pb, pe := s.l.pinLeases(tableID).FDBRangeKeys()
	tr.ClearRange(fdb.KeyRange{Begin: pb, End: pe})
	busy, err := s.capturing(tr, tableID)
	if err != nil || busy {
		return err
	}
	b, e := s.l.logTable(tableID).FDBRangeKeys()
	tr.ClearRange(fdb.KeyRange{Begin: b, End: e})
	return nil
}

// capturing reports whether an on-demand backup of the table is being
// taken (a capture start key exists; read with a conflict, so a capture
// starting concurrently makes the caller retry).
func (s *Service) capturing(tr fdb.Transaction, tableID string) (bool, error) {
	b, e := s.l.sub.Sub("s", tableID).FDBRangeKeys()
	kvs, err := tr.GetRange(fdb.KeyRange{Begin: b, End: e}, fdb.RangeOptions{Limit: 1}).GetSliceWithError()
	return len(kvs) > 0, err
}

// continuous renders a PITR state as ContinuousBackupsDescription.
func (s *Service) continuous(st *PITR) *api.ContinuousBackupsDescription {
	d := &api.ContinuousBackupsDescription{ContinuousBackupsStatus: api.Ptr(api.ContinuousBackupsStatusEnabled)}
	p := &api.PointInTimeRecoveryDescription{PointInTimeRecoveryStatus: api.Ptr(api.PointInTimeRecoveryStatusDisabled)}
	if st != nil && st.Enabled {
		p.PointInTimeRecoveryStatus = api.Ptr(api.PointInTimeRecoveryStatusEnabled)
		p.RecoveryPeriodInDays = api.Ptr(st.Days)
		if earliest, ok := s.earliest(st); ok {
			p.EarliestRestorableDateTime = api.NewTimestamp(earliest)
		}
		p.LatestRestorableDateTime = api.NewTimestamp(s.latest())
	}
	d.PointInTimeRecoveryDescription = p
	return d
}

// earliest is the earliest restorable time: when the base copy ended, or
// the point a compaction rolled the base to (also while it runs).
func (s *Service) earliest(st *PITR) (time.Time, bool) {
	if !st.BaseReady {
		return time.Time{}, false
	}
	ms := st.BaseMs
	if st.Compacting && st.CompactMs > ms {
		ms = st.CompactMs
	}
	return time.UnixMilli(ms), true
}

func (s *Service) latest() time.Time { return s.cfg.Now().Add(-s.cfg.LatestLag) }

// DescribeContinuousBackups describes a table's point-in-time recovery.
func (s *Service) DescribeContinuousBackups(ctx context.Context, in *api.DescribeContinuousBackupsInput) (*api.DescribeContinuousBackupsOutput, error) {
	if in.TableName == nil {
		return nil, validation(MsgTableNameRequired)
	}
	var v violations
	name, err := s.tableName(&v, in.TableName)
	if err != nil {
		return nil, err
	}
	if err := v.err(); err != nil {
		return nil, err
	}
	st, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (*PITR, error) {
		t, err := s.cat.Lookup(tr, name)
		if err != nil {
			return nil, err
		}
		if t == nil || t.Status == catalog.StatusDeleting {
			return nil, tableNotFound(name)
		}
		return s.readPITR(tr, t.ID)
	})
	if err != nil {
		return nil, err
	}
	return &api.DescribeContinuousBackupsOutput{ContinuousBackupsDescription: s.continuous(st)}, nil
}

// ---- RestoreTableToPointInTime.

// RestoreTableToPointInTime restores a table with point-in-time recovery
// into a new table as it was at RestoreDateTime (or the latest restorable
// time): the base image is copied into the target, then the journal is
// replayed up to the cut of that time (cut.go). The cut is pinned in the
// PITR state so that no compaction changes the base meanwhile.
func (s *Service) RestoreTableToPointInTime(ctx context.Context, in *api.RestoreTableToPointInTimeInput) (*api.RestoreTableToPointInTimeOutput, error) {
	ctx = context.WithoutCancel(ctx) // runs to its end if the client goes away (measured on DynamoDB for restores)
	o := overrides{billing: in.BillingModeOverride, pt: in.ProvisionedThroughputOverride, onDemand: in.OnDemandThroughputOverride,
		gsi: in.GlobalSecondaryIndexOverride, lsi: in.LocalSecondaryIndexOverride, sse: in.SSESpecificationOverride, vectors: in.VectorIndexOverride}
	if err := checkTarget(in.TargetTableName, o); err != nil {
		return nil, err
	}
	var source string
	switch {
	case in.SourceTableName != nil && in.SourceTableArn != nil:
		return nil, validation("Invalid Request: Only one of SourceTableName or SourceTableArn can be specified") // not verified
	case in.SourceTableName != nil:
		source = *in.SourceTableName
		var v violations
		if v.name(source, "sourceTableName"); len(v) > 0 {
			return nil, v.err()
		}
	case in.SourceTableArn != nil:
		parts := strings.SplitN(*in.SourceTableArn, ":", 6)
		if len(parts) != 6 || parts[0] != "arn" || parts[2] != "dynamodb" || !strings.HasPrefix(parts[5], "table/") || strings.Contains(parts[5][6:], "/") {
			return nil, validation("Invalid Request: SourceTableArn is not valid") // not verified
		}
		if parts[4] != s.cat.Config().Account {
			return nil, validation("This action is only supported by accounts that match the resource owner’s account.") // measured
		}
		source = parts[5][6:]
	default:
		return nil, validation("Invalid Request: Either SourceTableName or SourceTableArn must be specified") // not verified
	}
	latestReq := in.UseLatestRestorableTime != nil && *in.UseLatestRestorableTime
	if latestReq && in.RestoreDateTime != nil {
		return nil, validation("Invalid Request: Only one of RestoreDateTime or UseLatestRestorableTime can be specified") // not verified
	}
	if !latestReq && in.RestoreDateTime == nil {
		return nil, validation("Invalid Request: Either RestoreDateTime or UseLatestRestorableTime must be specified") // not verified
	}
	target := *in.TargetTableName
	now := s.cfg.Now()
	at := now.Add(-s.cfg.LatestLag)
	if !latestReq {
		at = in.RestoreDateTime.Time
	}

	// Outside the main transaction: the source, its window, and the cut.
	type pre struct {
		t       *catalog.Table
		st      *PITR
		limit   keys.Versionstamp
		baseEnd keys.Versionstamp
	}
	p, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (pre, error) {
		var p pre
		t, err := s.cat.Lookup(tr, source)
		if err != nil {
			return p, err
		}
		if t == nil || !t.Active() {
			return p, sourceTableNotFound(source)
		}
		st, err := s.readPITR(tr, t.ID)
		if err != nil {
			return p, err
		}
		if st == nil || !st.Enabled || !st.BaseReady {
			return p, pitrNotReady(source, st)
		}
		rv, err := tr.GetReadVersion().Get()
		if err != nil {
			return p, err
		}
		be, ok, err := readVersionstamp(tr, s.l.baseEndKey(t.ID))
		if err != nil {
			return p, err
		}
		if !ok {
			return p, pitrUnavailable(source)
		}
		return pre{t: t, st: st, limit: versionVS(rv), baseEnd: be}, nil
	})
	if err != nil {
		return nil, err
	}
	earliest, _ := s.earliest(p.st)
	if at.Before(earliest) || at.After(now.Add(-s.cfg.LatestLag)) {
		return nil, invalidRestoreTime(fmt.Sprintf("Invalid restore time %s: it must be between %s and %s", // not verified
			at.UTC().Format(time.RFC3339), earliest.UTC().Format(time.RFC3339), now.Add(-s.cfg.LatestLag).UTC().Format(time.RFC3339)))
	}
	cut, err := s.cutAt(ctx, p.t.ID, at, p.limit)
	if err != nil {
		return nil, err
	}
	if vsLess(cut, p.baseEnd) {
		cut = p.baseEnd // the base holds writes up to its end: no earlier cut
	}
	targetID := catalog.NewID()
	t, err := fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (*catalog.Table, error) {
		cur, err := s.cat.Lookup(tr, target)
		if err != nil {
			return nil, err
		}
		if cur != nil && cur.ID == targetID {
			return cur, nil
		}
		if err := s.targetFree(cur, target); err != nil {
			return nil, err
		}
		src, err := s.cat.Lookup(tr, source)
		if err != nil {
			return nil, err
		}
		if src == nil || src.ID != p.t.ID || !src.Active() {
			return nil, sourceTableNotFound(source)
		}
		st, err := s.readPITR(tr, src.ID)
		if err != nil {
			return nil, err
		}
		if st == nil || !st.Enabled || st.Base != p.st.Base || !st.BaseReady {
			return nil, pitrUnavailable(source)
		}
		if st.Compacting && vsLess(cut, st.CompactVS) {
			return nil, invalidRestoreTime("Invalid restore time: the restorable window moved, retry with a later time") // not verified
		}
		if be, ok, err := readVersionstamp(tr, s.l.baseEndKey(src.ID)); err != nil {
			return nil, err
		} else if !ok || vsLess(cut, be) { // a compaction ended since the cut was computed
			return nil, invalidRestoreTime("Invalid restore time: the restorable window moved, retry with a later time") // not verified
		}
		nt, err := s.buildTarget(src, target, o)
		if err != nil {
			return nil, err
		}
		nt.ID, nt.CreatedAt = targetID, now
		if err := nt.SetExt(RestoreExtName, RestoreExt{SourceTableArn: s.cat.TableARN(source), RestoreMs: at.UnixMilli()}); err != nil {
			return nil, err
		}
		created, err := s.cat.CreateTx(tr, nt)
		if err != nil {
			return nil, err
		}
		c := cut
		start := st.LogStart
		rp := restoreParams{Target: target, TargetID: targetID, Image: st.Base, KS: src.KeySchema, SourceID: src.ID, Cut: &c, Pin: targetID, LogStart: &start}
		if st.Pins == nil {
			st.Pins = map[string]keys.Versionstamp{}
		}
		st.Pins[targetID] = cut
		if st.Compacting {
			raw, err := jsonRaw(rp)
			if err != nil {
				return nil, err
			}
			st.Waiting = append(st.Waiting, raw)
			if err := s.trackRestore(tr, rp, ""); err != nil { // its job starts with the compaction's end
				return nil, err
			}
		} else if err := s.startPITRRestore(tr, rp); err != nil {
			return nil, err
		}
		return created, s.writePITR(tr, st)
	})
	if err != nil {
		return nil, err
	}
	return &api.RestoreTableToPointInTimeOutput{TableDescription: s.restoreResponse(t)}, nil
}

// ---- Restore targets.

type overrides struct {
	billing  *api.BillingMode
	pt       *api.ProvisionedThroughput
	onDemand *api.OnDemandThroughput
	gsi, lsi any
	sse      *api.SSESpecification
	vectors  []api.VectorIndex
}

// checkTarget validates TargetTableName and the index override names
// (measured order: the restore's own length text first, then the model
// constraints of the name, then the index names, LSIs first).
func checkTarget(name *string, o overrides) error {
	if name == nil {
		return validation(MsgTableNameRequired)
	}
	if n := utf16Len(*name); n < 3 || n > 255 {
		return validation(MsgTargetNameLength)
	}
	var v violations
	v.name(*name, "targetTableName")
	if lsi, ok := o.lsi.([]api.LocalSecondaryIndex); ok {
		for i, l := range lsi {
			if l.IndexName != nil {
				v.name(*l.IndexName, fmt.Sprintf("localSecondaryIndexOverride.%d.member.indexName", i+1))
			}
		}
	}
	if gsi, ok := o.gsi.([]api.GlobalSecondaryIndex); ok {
		for i, g := range gsi {
			if g.IndexName != nil {
				v.name(*g.IndexName, fmt.Sprintf("globalSecondaryIndexOverride.%d.member.indexName", i+1))
			}
		}
	}
	if err := v.err(); err != nil {
		return err
	}
	if err := catalog.CheckSSE(o.sse, "sSESpecificationOverride"); err != nil {
		return err
	}
	if gsi, ok := o.gsi.([]api.GlobalSecondaryIndex); ok {
		for _, g := range gsi {
			if g.WarmThroughput != nil {
				return validation("One or more parameter values were invalid: WarmThroughput is not supported on Global Secondary Indexes via RestoreTableFromBackup") // measured
			}
		}
	}
	// What a restored table would silently lack.
	if o.vectors != nil {
		return validation(catalog.MsgNoVectorIndex)
	}
	return catalog.CheckKMSKey(o.sse)
}

// buildTarget returns the descriptor of a table restored from src under
// name with the overrides, validated by the CreateTable rules
// (catalog.ValidateCreate), status CREATING.
func (s *Service) buildTarget(src *catalog.Table, name string, o overrides) (*catalog.Table, error) {
	td := s.cat.Describe(src, 0, 0)
	in := &api.CreateTableInput{TableName: api.Ptr(name), KeySchema: td.KeySchema}
	mode := src.Billing.Mode
	if o.billing != nil {
		mode = string(*o.billing)
	}
	in.BillingMode = api.Ptr(api.BillingMode(mode))
	used := map[string]bool{src.KeySchema.PartitionKey: true}
	if src.KeySchema.SortKey != "" {
		used[src.KeySchema.SortKey] = true
	}
	// LSIs: the backup's, or the override's (each must be one of the
	// backup's, unchanged).
	lsis := make([]api.LocalSecondaryIndex, 0, len(td.LocalSecondaryIndexes))
	for _, l := range td.LocalSecondaryIndexes {
		lsis = append(lsis, api.LocalSecondaryIndex{IndexName: l.IndexName, KeySchema: l.KeySchema, Projection: l.Projection})
	}
	if ov, ok := o.lsi.([]api.LocalSecondaryIndex); ok && ov != nil {
		var sel []api.LocalSecondaryIndex
		for _, l := range ov {
			i := slices.IndexFunc(lsis, func(b api.LocalSecondaryIndex) bool { return l.IndexName != nil && *b.IndexName == *l.IndexName })
			if i < 0 || !sameIndex(lsis[i].KeySchema, lsis[i].Projection, l.KeySchema, l.Projection) {
				return nil, validation("Invalid Request: LocalSecondaryIndexOverride does not match the backup's local secondary index " + strPtr(l.IndexName)) // not verified
			}
			sel = append(sel, lsis[i])
		}
		lsis = sel
	}
	// GSIs, the same way; a GSI entry may carry the restored index's
	// throughput.
	gsis := make([]api.GlobalSecondaryIndex, 0, len(td.GlobalSecondaryIndexes))
	for i, g := range td.GlobalSecondaryIndexes {
		if src.GSIs[i].Status == catalog.StatusDeleting {
			continue // being deleted: not restored
		}
		gi := api.GlobalSecondaryIndex{IndexName: g.IndexName, KeySchema: g.KeySchema, Projection: g.Projection, OnDemandThroughput: g.OnDemandThroughput}
		// With BillingModeOverride PROVISIONED each GSI's throughput comes
		// from the override list only, not what the descriptor kept (for
		// an on-demand backup, from before a switch): the measured message
		// names the index.
		stale := o.billing != nil && mode == catalog.BillingProvisioned
		if ix := src.GSIs[i]; ix.Read > 0 && ix.Write > 0 && !stale {
			gi.ProvisionedThroughput = &api.ProvisionedThroughput{ReadCapacityUnits: api.Ptr(ix.Read), WriteCapacityUnits: api.Ptr(ix.Write)}
		}
		gsis = append(gsis, gi)
	}
	if ov, ok := o.gsi.([]api.GlobalSecondaryIndex); ok && ov != nil {
		var sel []api.GlobalSecondaryIndex
		for _, g := range ov {
			i := slices.IndexFunc(gsis, func(b api.GlobalSecondaryIndex) bool { return g.IndexName != nil && *b.IndexName == *g.IndexName })
			if i < 0 || !sameIndex(gsis[i].KeySchema, gsis[i].Projection, g.KeySchema, g.Projection) {
				return nil, validation("Invalid Request: GlobalSecondaryIndexOverride does not match the backup's global secondary index " + strPtr(g.IndexName)) // not verified
			}
			gi := gsis[i]
			if g.ProvisionedThroughput != nil {
				gi.ProvisionedThroughput = g.ProvisionedThroughput
			}
			if g.OnDemandThroughput != nil {
				gi.OnDemandThroughput = g.OnDemandThroughput
			}
			sel = append(sel, gi)
		}
		gsis = sel
	}
	for i := range gsis {
		if mode == catalog.BillingProvisioned && gsis[i].ProvisionedThroughput == nil && o.billing == nil &&
			src.Billing.Mode == catalog.BillingProvisioned && src.Billing.Read > 0 {
			// A PROVISIONED backup's GSI without throughput of its own takes
			// the table's (not verified).
			gsis[i].ProvisionedThroughput = &api.ProvisionedThroughput{ReadCapacityUnits: api.Ptr(src.Billing.Read), WriteCapacityUnits: api.Ptr(src.Billing.Write)}
		}
		if mode == catalog.BillingProvisioned && gsis[i].ProvisionedThroughput == nil {
			return nil, validation("Invalid Request: Must override ProvisionedThroughput if BillingMode is overridden to PROVISIONED for index " + *gsis[i].IndexName) // measured
		}
		if mode == catalog.BillingPayPerRequest {
			gsis[i].ProvisionedThroughput = nil
		}
	}
	if len(lsis) > 0 {
		in.LocalSecondaryIndexes = lsis
	}
	if len(gsis) > 0 {
		in.GlobalSecondaryIndexes = gsis
	}
	for _, l := range lsis {
		for _, k := range l.KeySchema {
			used[*k.AttributeName] = true
		}
	}
	for _, g := range gsis {
		for _, k := range g.KeySchema {
			used[*k.AttributeName] = true
		}
	}
	for _, a := range src.AttributeDefinitions {
		if used[a.Name] {
			in.AttributeDefinitions = append(in.AttributeDefinitions, api.AttributeDefinition{AttributeName: api.Ptr(a.Name), AttributeType: api.Ptr(api.ScalarAttributeType(a.Type))})
		}
	}
	if mode == catalog.BillingProvisioned {
		switch {
		case o.pt != nil:
			in.ProvisionedThroughput = o.pt
		case src.Billing.Read > 0 && src.Billing.Write > 0:
			in.ProvisionedThroughput = &api.ProvisionedThroughput{ReadCapacityUnits: api.Ptr(src.Billing.Read), WriteCapacityUnits: api.Ptr(src.Billing.Write)}
		default:
			return nil, validation("Invalid Request: Must override ProvisionedThroughput if BillingMode is overridden to PROVISIONED") // not verified
		}
	}
	in.OnDemandThroughput = td.OnDemandThroughput
	if o.onDemand != nil {
		in.OnDemandThroughput = o.onDemand
	}
	switch {
	case o.sse != nil:
		in.SSESpecification = o.sse
	case td.SSEDescription != nil:
		in.SSESpecification = &api.SSESpecification{Enabled: api.Ptr(true)}
	}
	t, err := catalog.ValidateCreate(in)
	if err != nil {
		return nil, err
	}
	t.Status = catalog.StatusCreating
	now := s.cfg.Now()
	if t.Billing.Mode == catalog.BillingPayPerRequest {
		t.Billing.LastUpdateToPayPerRequest = now
	}
	for _, ix := range t.Indexes() {
		ix.CreatedAt = now
	}
	return t, nil
}

func sameIndex(ks1 []api.KeySchemaElement, p1 *api.Projection, ks2 []api.KeySchemaElement, p2 *api.Projection) bool {
	if len(ks1) != len(ks2) || p1 == nil || p2 == nil {
		return false
	}
	for i := range ks1 {
		if strPtr(ks1[i].AttributeName) != strPtr(ks2[i].AttributeName) || ks1[i].KeyType == nil || ks2[i].KeyType == nil || *ks1[i].KeyType != *ks2[i].KeyType {
			return false
		}
	}
	if p1.ProjectionType == nil || p2.ProjectionType == nil || *p1.ProjectionType != *p2.ProjectionType {
		return false
	}
	a, b := slices.Clone(p1.NonKeyAttributes), slices.Clone(p2.NonKeyAttributes)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

func strPtr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func jsonRaw(v any) (json.RawMessage, error) { return json.Marshal(v) }
