package ttl

import (
	"context"
	"encoding/json"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Messages of UpdateTimeToLive and DescribeTimeToLive, word for word from
// DynamoDB Local (testdata/oracle_ttl.json) unless marked otherwise.
const (
	MsgSpecNull        = "TimeToLiveSpecification cannot be null"
	MsgAttributeNull   = "AttributeName cannot be null when time to live is being enabled"
	MsgAlreadyEnabled  = "TimeToLive is already enabled"
	MsgAlreadyDisabled = "TimeToLive is already disabled"
	// MsgDifferentAttr is followed by the attribute in use, as by the
	// service (DynamoDB Local leaves it out).
	MsgDifferentAttr = "TimeToLive is active on a different AttributeName: current AttributeName is "
	// MsgInProgress answers a change while the previous one is still in
	// progress (ENABLING). DynamoDB Local never shows ENABLING; this is the
	// real service's message for changes too close together (not verified).
	MsgInProgress = "Time to live has been modified multiple times within a fixed interval"
)

func validation(msg string) error { return protocol.NewValidationException(msg) }

// table is Catalog.Get with the control plane's wording for a missing table.
func (s *Service) table(ctx context.Context, name string) (*catalog.Table, error) {
	t, err := s.Catalog.Get(ctx, name)
	if protocol.IsError(err, "ResourceNotFoundException") {
		return nil, catalog.TableNotFound(name)
	}
	return t, err
}

// DescribeTimeToLive implements the operation.
func (s *Service) DescribeTimeToLive(ctx context.Context, in *api.DescribeTimeToLiveInput) (*api.DescribeTimeToLiveOutput, error) {
	name, err := s.Catalog.ControlTableName(in.TableName)
	if err != nil {
		return nil, err
	}
	t, err := s.table(ctx, name)
	if err != nil {
		return nil, err
	}
	return &api.DescribeTimeToLiveOutput{TimeToLiveDescription: Describe(t)}, nil
}

// Describe returns the TimeToLiveDescription of a table: the attribute is
// given unless TTL is disabled.
func Describe(t *catalog.Table) *api.TimeToLiveDescription {
	st := Status(t)
	d := &api.TimeToLiveDescription{TimeToLiveStatus: api.Ptr(st)}
	if st != api.TimeToLiveStatusDisabled {
		d.AttributeName = api.Ptr(t.TTL.AttributeName)
	}
	return d
}

// attributeNameFault refuses a name out of 1 to 255 bytes (counted as
// DynamoDB Local does; not measured on the service).
func attributeNameFault(name string) error {
	var c protocol.Constraints
	const member = "timeToLiveSpecification.attributeName"
	switch n := len(name); {
	case n < 1:
		c.Value(name, member, protocol.MinLength(1))
	case n > 255:
		c.Value(name, member, protocol.MaxLength(255))
	}
	return c.Err()
}

// validate checks a TimeToLiveSpecification against the table, in
// DynamoDB Local's order (the table exists already).
func validate(t *catalog.Table, spec *api.TimeToLiveSpecification) error {
	if spec == nil {
		return validation(MsgSpecNull)
	}
	if spec.AttributeName == nil || spec.Enabled == nil {
		return validation(MsgAttributeNull)
	}
	name := *spec.AttributeName
	cur := t.TTL
	if *spec.Enabled {
		if err := attributeNameFault(name); err != nil {
			return err
		}
		if cur.Enabled {
			if cur.AttributeName != name {
				return validation(MsgDifferentAttr + cur.AttributeName)
			}
			return validation(MsgAlreadyEnabled)
		}
		return nil
	}
	if !cur.Enabled {
		return validation(MsgAlreadyDisabled)
	}
	if cur.AttributeName != name {
		return validation(MsgDifferentAttr + cur.AttributeName)
	}
	if StateOf(t).Status != string(api.TimeToLiveStatusEnabled) {
		return validation(MsgInProgress)
	}
	return nil
}

// UpdateTimeToLive implements the operation. Enabling indexes the existing
// items: in this transaction when the table holds at most
// Config.InlineItems items (1 MB), which makes TTL ENABLED at once;
// otherwise TTL is ENABLING until a KindBackfill job has indexed the rest
// (the hook indexes every write from this commit on). Disabling clears the
// whole TTL index with one ClearRange, so DISABLING is never observed.
// The change carries an idempotency marker (D11): a commit_unknown_result
// replay returns the first answer instead of "already enabled".
func (s *Service) UpdateTimeToLive(ctx context.Context, in *api.UpdateTimeToLiveInput) (*api.UpdateTimeToLiveOutput, error) {
	name, err := s.Catalog.ControlTableName(in.TableName)
	if err != nil {
		return nil, err
	}
	t0, err := s.table(ctx, name)
	if err != nil {
		return nil, err
	}
	if err := validate(t0, in.TimeToLiveSpecification); err != nil {
		// Checked again in the transaction; failing early saves it.
		return nil, err
	}
	spec := in.TimeToLiveSpecification
	out := &api.UpdateTimeToLiveOutput{TimeToLiveSpecification: &api.TimeToLiveSpecification{
		AttributeName: api.Ptr(*spec.AttributeName), Enabled: api.Ptr(*spec.Enabled)}}
	m := fdbx.Marker[struct{}]{
		Key:    keys.MarkerKey(t0.Prefix, []byte(protocol.NewUUID())),
		Encode: func(struct{}) ([]byte, error) { return nil, nil },
		Decode: func([]byte) (struct{}, error) { return struct{}{}, nil },
	}
	_, err = fdbx.RunIdempotent(ctx, s.Engine.DB, m, func(tr fdb.Transaction) (struct{}, error) {
		cur, err := s.Catalog.ReadForUpdate(tr, name)
		if err != nil {
			return struct{}{}, err
		}
		if cur == nil || !cur.Active() || cur.ID != t0.ID {
			return struct{}{}, catalog.TableNotFound(name)
		}
		if err := validate(cur, spec); err != nil {
			return struct{}{}, err
		}
		t := cur.Clone()
		if *spec.Enabled {
			err = s.enableTx(tr, t, *spec.AttributeName)
		} else {
			err = disableTx(tr, t)
		}
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, s.Catalog.Save(tr, t)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// BackfillParams are the parameters of a KindBackfill job.
type BackfillParams struct {
	Table string `json:"table"`
	ID    string `json:"id"`
	Gen   int64  `json:"gen"`
}

// enableTx turns TTL on in t (a clone saved by the caller) and indexes the
// existing items, inline or through a backfill job.
func (s *Service) enableTx(tr fdb.Transaction, t *catalog.Table, attr string) error {
	st := StateOf(t)
	st.Gen++
	t.TTL = catalog.TTL{AttributeName: attr, Enabled: true}
	now := s.cfg.Now()
	b, e := keys.SpaceRange(t.Prefix, keys.TagItem)
	res, err := engine.ScanItems(tr, t, engine.RangeOptions{Begin: b, End: e, Limit: s.cfg.InlineItems, MaxBytes: s.cfg.MaxBytes},
		func(r engine.ItemRecord) (bool, error) { return true, indexItem(tr, t, r.Item, now) })
	if err != nil {
		return err
	}
	st.Status = string(api.TimeToLiveStatusEnabled)
	if res.More {
		st.Status = string(api.TimeToLiveStatusEnabling)
		if s.Catalog.Jobs != nil {
			ranges := make([][2][]byte, backfillSegments)
			for i := range ranges {
				rb, re, err := keys.SegmentRange(t.Prefix, i, backfillSegments)
				if err != nil {
					return err
				}
				ranges[i] = [2][]byte{rb, re}
			}
			if _, err := s.Catalog.Jobs.EnqueueTx(tr, KindBackfill, BackfillParams{Table: t.Name, ID: t.ID, Gen: st.Gen}, ranges); err != nil {
				return err
			}
		}
	}
	return t.SetExt(ExtName, st)
}

// disableTx turns TTL off in t and clears the TTL index.
func disableTx(tr fdb.Transaction, t *catalog.Table) error {
	st := StateOf(t)
	t.TTL = catalog.TTL{}
	b, e := keys.SpaceRange(t.Prefix, keys.TagTTL)
	tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)})
	st.Status = string(api.TimeToLiveStatusDisabled)
	return t.SetExt(ExtName, st)
}

// decodeParams decodes job parameters.
func decodeParams(raw json.RawMessage, v any) error { return json.Unmarshal(raw, v) }
