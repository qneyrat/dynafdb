package streams

import (
	"bytes"
	"context"
	"encoding/binary"
	"sort"
	"strings"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// API limits.
const (
	MaxListLimit     = 100
	MaxDescribeLimit = 100
	MaxRecordsLimit  = 1000
	// MaxRecordsBytes is the size of a GetRecords page (1 MB), counted on
	// the stored records.
	MaxRecordsBytes = 1 << 20
)

// StreamARN returns the ARN of a stream of a table.
func (s *Service) StreamARN(table, label string) string {
	return s.cat.TableARN(table) + "/stream/" + label
}

// parseARN splits a stream ARN of this deployment into table and label.
func (s *Service) parseARN(arn string) (table, label string, ok bool) {
	rest, ok := strings.CutPrefix(arn, s.cat.TableARN(""))
	if !ok {
		return "", "", false
	}
	i := strings.LastIndex(rest, "/stream/")
	if i <= 0 || i+len("/stream/") == len(rest) {
		return "", "", false
	}
	return rest[:i], rest[i+len("/stream/"):], true
}

// resolved is a stream found by its ARN.
type resolved struct {
	t      *catalog.Table
	st     *State
	stream *Stream
}

// resolve finds a stream by ARN in tr (nil stream when it does not exist).
func (s *Service) resolve(tr fdb.ReadTransaction, arn string) (resolved, error) {
	name, label, ok := s.parseARN(arn)
	if !ok {
		return resolved{}, nil
	}
	t, err := s.cat.Lookup(tr, name)
	if err != nil {
		return resolved{}, err
	}
	if t != nil && t.Active() {
		st, err := s.cache.get(t)
		if err != nil {
			return resolved{}, err
		}
		if x := st.Stream(label); x != nil {
			return resolved{t: t, st: st, stream: x}, nil
		}
	}
	// A stream of a table dropped under this name (records.go).
	tbs, err := s.deadStreams(tr, name)
	if err != nil {
		return resolved{}, err
	}
	for _, tb := range tbs {
		if x := tb.State.Stream(label); x != nil {
			return resolved{t: tb.table, st: tb.State, stream: x}, nil
		}
	}
	return resolved{}, nil
}

// ---- ListStreams

// ListStreams lists the streams of the cell, or of one table, the way
// DynamoDB Local pages them: pages follow the streams oldest first (tables
// in name order, then labels), and each page is returned newest first.
// Disabled streams stay listed for the retention period.
func (s *Service) ListStreams(ctx context.Context, in *api.ListStreamsInput) (*api.ListStreamsOutput, error) {
	limit := MaxListLimit
	if in.Limit != nil {
		if *in.Limit < 1 {
			return nil, limitMin(*in.Limit)
		}
		if *in.Limit > MaxListLimit {
			return nil, validation(MsgListLimitMax)
		}
		limit = int(*in.Limit)
	}
	type entry struct{ table, label string }
	empty := &api.ListStreamsOutput{Streams: []api.Stream{}}
	startTable, startLabel := "", ""
	if in.TableName != nil && !catalog.ValidTableName(*in.TableName) {
		return nil, validation(MsgListStreamsTableName)
	}
	if in.ExclusiveStartStreamArn != nil {
		if err := s.checkARNShape(*in.ExclusiveStartStreamArn, false); err != nil {
			return nil, err
		}
		var ok bool
		if startTable, startLabel, ok = s.parseARN(*in.ExclusiveStartStreamArn); !ok {
			return empty, nil
		}
		if in.TableName != nil && *in.TableName != startTable {
			return empty, nil
		}
	}
	probe := startElsewhere(ctx) // nil but with several cells (placement.go)
	entries, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) ([]entry, error) {
		var out []entry
		// add appends the streams of a table, oldest first, after the
		// start label for the start table. It reports false when the start
		// stream does not exist.
		add := func(name string) (bool, error) {
			t, err := s.cat.Lookup(tr, name)
			if err != nil {
				return false, err
			}
			skipping := name == startTable && startLabel != ""
			// The streams of tables dropped under this name (records.go)
			// come first, and are listed only for a TableName: the
			// cell-wide listing shows live tables' streams (the start
			// stream is still looked for among the dropped ones, for a
			// table dropped between two pages).
			var ss []*Stream
			dead := 0
			if in.TableName != nil || skipping {
				tbs, err := s.deadStreams(tr, name)
				if err != nil {
					return false, err
				}
				for _, tb := range tbs {
					ss = append(ss, tb.State.Streams...)
				}
				dead = len(ss)
			}
			if t != nil && t.Active() {
				st, err := s.cache.get(t)
				if err != nil {
					return false, err
				}
				ss = append(ss, st.Streams...)
			}
			found := !skipping
			if skipping && probe != nil {
				found = true // the start stream may be in another cell (placement.go)
			}
			for i, x := range ss {
				if len(out) > limit {
					break
				}
				if skipping && probe != nil {
					if x.Label == startLabel {
						probe.found.Store(true)
					}
					if x.Label <= startLabel {
						continue
					}
					skipping = false
				}
				if skipping {
					if x.Label == startLabel {
						skipping, found = false, true
					}
					continue
				}
				if i < dead && in.TableName == nil {
					continue
				}
				out = append(out, entry{name, x.Label})
			}
			return found, nil
		}
		if in.TableName != nil {
			if ok, err := add(*in.TableName); err != nil || !ok {
				return nil, err
			}
			return out, nil
		}
		after := ""
		if startTable != "" {
			if ok, err := add(startTable); err != nil || !ok {
				return nil, err
			}
			after = startTable
		}
		for len(out) <= limit {
			names, more, err := s.cat.ListNames(tr, after, 100)
			if err != nil {
				return nil, err
			}
			for _, n := range names {
				if _, err := add(n); err != nil {
					return nil, err
				}
				if len(out) > limit {
					break
				}
			}
			if !more || len(names) == 0 {
				break
			}
			after = names[len(names)-1]
		}
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	more := len(entries) > limit
	if more {
		entries = entries[:limit]
	}
	res := &api.ListStreamsOutput{Streams: make([]api.Stream, 0, len(entries))}
	for i := len(entries) - 1; i >= 0; i-- {
		e := entries[i]
		res.Streams = append(res.Streams, api.Stream{StreamArn: api.Ptr(s.StreamARN(e.table, e.label)), TableName: api.Ptr(e.table), StreamLabel: api.Ptr(e.label)})
	}
	if more {
		// The newest stream of the page, as DynamoDB Local does.
		res.LastEvaluatedStreamArn = res.Streams[0].StreamArn
	}
	return res, nil
}

// ---- DescribeStream

// checkShardIDLen applies the model's ShardId length constraint (28 to 65).
func checkShardIDLen(v, member string) error {
	if len(v) < 28 {
		return lengthErr(v, member, true, 28)
	}
	if len(v) > 65 {
		return lengthErr(v, member, false, 65)
	}
	return nil
}

// DescribeStream describes a stream and its shards (generations in order,
// shards by index), with SequenceNumberRange from the generation
// boundaries and ParentShardId for the shards of a split.
func (s *Service) DescribeStream(ctx context.Context, in *api.DescribeStreamInput) (*api.DescribeStreamOutput, error) {
	if in.StreamArn == nil {
		return nil, validation(MsgInvalidStreamArn)
	}
	limit := MaxDescribeLimit
	if in.Limit != nil {
		if *in.Limit < 1 {
			return nil, limitMin(*in.Limit)
		}
		if *in.Limit > MaxDescribeLimit {
			return nil, validation(MsgDescribeLimitMax)
		}
		limit = int(*in.Limit)
	}
	if in.ExclusiveStartShardId != nil {
		if err := checkShardIDLen(*in.ExclusiveStartShardId, "exclusiveStartShardId"); err != nil {
			return nil, err
		}
	}
	childOf, filtered := "", false
	if f := in.ShardFilter; f != nil {
		if f.Type == nil || *f.Type != "CHILD_SHARDS" {
			return nil, validation(MsgShardFilterType)
		}
		if in.ExclusiveStartShardId != nil {
			return nil, validation(MsgShardFilterAndStart)
		}
		if f.ShardId != nil {
			if err := checkShardIDLen(*f.ShardId, "shardFilter.shardId"); err != nil {
				return nil, err
			}
			childOf = *f.ShardId
		}
		filtered = true
	}
	arn := *in.StreamArn
	if err := s.checkARNShape(arn, true); err != nil {
		return nil, err
	}
	type res struct {
		r resolved
		b bounds
	}
	r, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (res, error) {
		r, err := s.resolve(tr, arn)
		if err != nil || r.stream == nil {
			return res{}, err
		}
		b, err := s.store.readBounds(tr, r.t.ID)
		return res{r, b}, err
	})
	if err != nil {
		return nil, err
	}
	if r.r.stream == nil {
		return nil, streamNotFound(arn)
	}
	t, stream := r.r.t, r.r.stream
	shards := make([]api.Shard, 0)
	for _, g := range stream.Gens {
		parent := stream.Gen(g.Parent)
		b := r.b[g.Num]
		for i := 0; i < g.Shards; i++ {
			sh := api.Shard{ShardId: api.Ptr(ShardID(g, i))}
			if b[0] != nil {
				sh.SequenceNumberRange = &api.SequenceNumberRange{StartingSequenceNumber: api.Ptr(FormatSeq(g.expose(*b[0])))}
				if g.Closed && b[1] != nil {
					sh.SequenceNumberRange.EndingSequenceNumber = api.Ptr(FormatSeq(g.expose(*b[1])))
				}
			}
			if parent != nil {
				sh.ParentShardId = api.Ptr(ShardID(parent, i%parent.Shards))
			}
			shards = append(shards, sh)
		}
	}
	sort.SliceStable(shards, func(i, j int) bool { return *shards[i].ShardId < *shards[j].ShardId })
	if filtered {
		kept := shards[:0]
		for _, sh := range shards {
			if childOf != "" && sh.ParentShardId != nil && *sh.ParentShardId == childOf {
				kept = append(kept, sh)
			}
		}
		shards = kept
	}
	if in.ExclusiveStartShardId != nil {
		start := *in.ExclusiveStartShardId
		i := sort.Search(len(shards), func(i int) bool { return *shards[i].ShardId > start })
		shards = shards[i:]
	}
	desc := &api.StreamDescription{
		StreamArn:               api.Ptr(arn),
		StreamLabel:             api.Ptr(stream.Label),
		StreamStatus:            api.Ptr(api.StreamStatus(stream.Status())),
		StreamViewType:          api.Ptr(api.StreamViewType(stream.ViewType)),
		CreationRequestDateTime: api.NewTimestamp(stream.Created),
		TableName:               api.Ptr(t.Name),
		KeySchema:               keySchema(t),
	}
	if len(shards) > limit {
		shards = shards[:limit]
		desc.LastEvaluatedShardId = shards[limit-1].ShardId
	}
	desc.Shards = shards
	return &api.DescribeStreamOutput{StreamDescription: desc}, nil
}

func keySchema(t *catalog.Table) []api.KeySchemaElement {
	out := []api.KeySchemaElement{{AttributeName: api.Ptr(t.KeySchema.PartitionKey), KeyType: api.Ptr(api.KeyType("HASH"))}}
	if t.KeySchema.HasSortKey() {
		out = append(out, api.KeySchemaElement{AttributeName: api.Ptr(t.KeySchema.SortKey), KeyType: api.Ptr(api.KeyType("RANGE"))})
	}
	return out
}

// ---- GetShardIterator

// Shard iterator types.
const (
	IterTrimHorizon = "TRIM_HORIZON"
	IterLatest      = "LATEST"
	IterAt          = "AT_SEQUENCE_NUMBER"
	IterAfter       = "AFTER_SEQUENCE_NUMBER"
)

// latestVS is a versionstamp after every record committed at or before
// read version rv.
func latestVS(rv int64) keys.Versionstamp {
	var vs keys.Versionstamp
	binary.BigEndian.PutUint64(vs[:8], uint64(rv))
	vs[8], vs[9], vs[10], vs[11] = 0xFF, 0xFF, 0xFF, 0xFF
	return vs
}

// GetShardIterator returns an iterator on a shard.
func (s *Service) GetShardIterator(ctx context.Context, in *api.GetShardIteratorInput) (*api.GetShardIteratorOutput, error) {
	if in.ShardId == nil {
		return nil, validation(MsgNoShardID)
	}
	if in.StreamArn == nil {
		return nil, validation(MsgStreamArnMissing)
	}
	var typ string
	if in.ShardIteratorType != nil {
		typ = string(*in.ShardIteratorType)
	}
	switch typ {
	case IterTrimHorizon, IterLatest:
		if in.SequenceNumber != nil {
			return nil, validation(MsgSeqNotAllowed)
		}
	case IterAt, IterAfter:
		if in.SequenceNumber == nil {
			return nil, validation(MsgSeqMissing)
		}
	default:
		var v *string
		if in.ShardIteratorType != nil {
			v = &typ
		}
		return nil, shardIteratorTypeErr(v)
	}
	var seq keys.Versionstamp
	if in.SequenceNumber != nil {
		if n := seqLen(*in.SequenceNumber); n < 21 {
			return nil, lengthErr(*in.SequenceNumber, "sequenceNumber", true, 21)
		} else if n > 40 {
			return nil, lengthErr(*in.SequenceNumber, "sequenceNumber", false, 40)
		}
		var ok bool
		if seq, ok = ParseSeq(*in.SequenceNumber); !ok {
			return nil, validation(MsgSeqNotInShard)
		}
	}
	key, err := s.store.signingKey(ctx, s.db)
	if err != nil {
		return nil, err
	}
	arn := *in.StreamArn
	if err := s.checkARNShape(arn, true); err != nil {
		return nil, err
	}
	p, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (position, error) {
		r, err := s.resolve(tr, arn)
		if err != nil {
			return position{}, err
		}
		if r.stream == nil {
			return position{}, protocol404(MsgStreamDoesNotExist)
		}
		g, shard, ok := r.stream.FindShard(*in.ShardId)
		if !ok {
			return position{}, protocol404(MsgShardDoesNotExist)
		}
		p := position{TableID: r.t.ID, Gen: g.Num, Shard: shard}
		trim, err := s.store.readTrim(tr, r.t.ID, g.Num, shard)
		if err != nil {
			return position{}, err
		}
		switch typ {
		case IterTrimHorizon:
			p.VS = trim
		case IterLatest:
			rv, err := tr.GetReadVersion().Get()
			if err != nil {
				return position{}, err
			}
			p.VS, p.After = latestVS(rv), true
			if g.Closed {
				// After the end of a closed shard: no record. (The same as
				// the read version in one cell; a generation copied from
				// another cluster by a move holds that cluster's
				// versionstamps, unrelated to this read version.)
				b, err := s.store.readBounds(tr, r.t.ID)
				if err != nil {
					return position{}, err
				}
				if end := b[g.Num][1]; end != nil {
					p.VS = *end
				}
			}
		default:
			b, err := s.store.readBounds(tr, r.t.ID)
			if err != nil {
				return position{}, err
			}
			gb := b[g.Num]
			seq, ok := g.stored(seq)
			if !ok || (gb[0] != nil && bytes.Compare(seq[:], gb[0][:]) < 0) || (g.Closed && gb[1] != nil && bytes.Compare(seq[:], gb[1][:]) > 0) {
				return position{}, validation(MsgSeqNotInShard)
			}
			p.VS, p.After = seq, typ == IterAfter
			if trimmedAt(p, trim) {
				return position{}, trimmed()
			}
		}
		return p, nil
	})
	if err != nil {
		return nil, err
	}
	p.IssuedMs = s.cfg.Now().UnixMilli()
	return &api.GetShardIteratorOutput{ShardIterator: api.Ptr(encodeIterator(key, arn, p))}, nil
}

// trimmedAt reports whether a position starts before the trim point: some
// of the records it designates were purged.
func trimmedAt(p position, trim keys.Versionstamp) bool {
	c := bytes.Compare(p.VS[:], trim[:])
	if p.After {
		// Records > VS: trimmed when VS+1 < trim.
		next, ok := nextVS(p.VS)
		return ok && bytes.Compare(next[:], trim[:]) < 0
	}
	return c < 0
}

// nextVS returns vs+1 (false on overflow).
func nextVS(vs keys.Versionstamp) (keys.Versionstamp, bool) {
	for i := len(vs) - 1; i >= 0; i-- {
		vs[i]++
		if vs[i] != 0 {
			return vs, true
		}
	}
	return vs, false
}

// ---- GetRecords

// GetRecords reads records of a shard from an iterator: at most Limit
// records and about 1 MB, in sequence order. NextShardIterator is omitted
// once a closed shard has been read to its end.
func (s *Service) GetRecords(ctx context.Context, in *api.GetRecordsInput) (*api.GetRecordsOutput, error) {
	if in.ShardIterator == nil || *in.ShardIterator == "" || len(*in.ShardIterator) > MaxIteratorLen {
		return nil, validation(MsgInvalidShardIterator)
	}
	key, err := s.store.signingKey(ctx, s.db)
	if err != nil {
		return nil, err
	}
	arn, p, ok := decodeIterator(key, *in.ShardIterator)
	if !ok {
		// Issued by the cell a moved table came from (migrate.go)?
		if arn, p, ok = s.decodeForeign(ctx, *in.ShardIterator); !ok {
			return nil, validation(MsgInvalidShardIterator)
		}
	}
	limit := MaxRecordsLimit
	if in.Limit != nil {
		if *in.Limit < 1 {
			return nil, limitMin(*in.Limit)
		}
		if *in.Limit > MaxRecordsLimit {
			return nil, validation(MsgGetRecordsLimitMax)
		}
		limit = int(*in.Limit)
	}
	now := s.cfg.Now()
	if now.UnixMilli()-p.IssuedMs > s.cfg.IteratorTTL.Milliseconds() {
		return nil, expiredIterator()
	}
	region := s.cat.Config().Region
	type page struct {
		records []api.Record
		next    *position
	}
	pg, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (page, error) {
		r, err := s.resolve(tr, arn)
		if err != nil {
			return page{}, err
		}
		if r.stream == nil || r.t.ID != p.TableID {
			return page{}, streamNotFound(arn)
		}
		g := r.stream.Gen(p.Gen)
		if g == nil {
			return page{}, trimmed() // the generation expired
		}
		if p.Shard >= g.Shards {
			return page{}, protocol404(MsgInvalidShardInIterator)
		}
		trim, err := s.store.readTrim(tr, r.t.ID, g.Num, p.Shard)
		if err != nil {
			return page{}, err
		}
		if trimmedAt(p, trim) {
			return page{}, trimmed()
		}
		recs, last, exhausted, err := s.readShard(tr, r.st.recPrefix(r.t), g.Num, p, limit)
		if err != nil {
			return page{}, err
		}
		out := page{records: make([]api.Record, 0, len(recs))}
		for i, rec := range recs {
			out.records = append(out.records, rec.render(r.t.ID, region, r.stream.ViewType, g.expose(last[i])))
		}
		if g.Closed && exhausted {
			return out, nil
		}
		next := p
		if len(recs) > 0 {
			next.VS, next.After = last[len(last)-1], true
		}
		out.next = &next
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	res := &api.GetRecordsOutput{Records: pg.records}
	if pg.next != nil {
		pg.next.IssuedMs = now.UnixMilli()
		res.NextShardIterator = api.Ptr(encodeIterator(key, arn, *pg.next))
	}
	return res, nil
}

// readShard reads up to limit whole records (and about MaxRecordsBytes)
// from a position. It returns the records, their versionstamps, and
// whether the shard's range was read to its end.
func (s *Service) readShard(tr fdb.ReadTransaction, prefix []byte, gen uint64, p position, limit int) ([]*Record, []keys.Versionstamp, bool, error) {
	var begin, end []byte
	if p.After {
		begin, end = keys.StreamRangeAfter(prefix, gen, uint64(p.Shard), p.VS)
	} else {
		begin, end = keys.StreamRangeAt(prefix, gen, uint64(p.Shard), p.VS)
	}
	it := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(begin), End: fdb.Key(end)}, fdb.RangeOptions{Mode: fdb.StreamingModeIterator}).Iterator()
	var (
		recs  []*Record
		vss   []keys.Versionstamp
		total int
		cur   keys.Versionstamp
		buf   []byte
		have  bool
	)
	// flush decodes the record in buf; it reports false when the page is
	// full and the record must not be returned.
	flush := func() (bool, error) {
		if !have {
			return true, nil
		}
		if len(recs) > 0 && total+len(buf) > MaxRecordsBytes {
			return false, nil
		}
		rec, err := decodeRecord(buf)
		if err != nil {
			return false, err
		}
		recs, vss = append(recs, rec), append(vss, cur)
		total += len(buf)
		have, buf = false, nil
		return true, nil
	}
	for it.Advance() {
		kv, err := it.Get()
		if err != nil {
			return nil, nil, false, err
		}
		_, _, vs, chunk, err := keys.DecodeStreamKey(prefix, kv.Key)
		if err != nil {
			return nil, nil, false, err
		}
		if !have || vs != cur {
			ok, err := flush()
			if err != nil {
				return nil, nil, false, err
			}
			if !ok || len(recs) >= limit || total >= MaxRecordsBytes {
				return recs, vss, false, nil
			}
			if chunk != 0 {
				continue // a record whose first chunks were purged
			}
			cur, have = vs, true
		}
		buf = append(buf, kv.Value...)
	}
	ok, err := flush()
	if err != nil {
		return nil, nil, false, err
	}
	return recs, vss, ok, nil
}
