package streams

import (
	"bytes"
	"context"
	"encoding/binary"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// API limits.
const (
	MaxListLimit     = 100
	MaxDescribeLimit = 100
	MaxRecordsLimit  = 1000
	// PageBytes ends a GetRecords page: the record that brings the page to
	// this size (Record.pageBytes) is its last.
	PageBytes = 512 << 10
	// MaxRecordsBytes bounds a GetRecords page too, counted on the stored
	// records: Record.pageBytes leaves old images out.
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

// ListStreams lists the streams of the cell, or of one table: tables in name
// order, the streams of a table newest first. A page that holds Limit streams
// has a LastEvaluatedStreamArn, its last stream, even when nothing follows
// (ExtendDB suite, tests/python/test_stream_disable_fold.py; DynamoDB Local
// pages the oldest streams first). Disabled streams stay listed for the
// retention period.
func (s *Service) ListStreams(ctx context.Context, in *api.ListStreamsInput) (*api.ListStreamsOutput, error) {
	var c protocol.Constraints
	if in.Limit != nil && *in.Limit < 1 {
		c.At("limit", protocol.AtLeast(1))
	}
	checkLength(&c, in.ExclusiveStartStreamArn, "exclusiveStartStreamArn", 37, 1024)
	if err := c.Err(); err != nil {
		return nil, err
	}
	limit := MaxListLimit
	if in.Limit != nil {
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
			return nil, validation(MsgListStreamsStart + *in.ExclusiveStartStreamArn)
		}
	}
	probe := startElsewhere(ctx) // nil but with several cells (placement.go)
	entries, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) ([]entry, error) {
		var out []entry
		// add appends the streams of a table, newest first, after the
		// start label for the start table. It reports false when the start
		// stream does not exist.
		add := func(name string) (bool, error) {
			t, err := s.cat.Lookup(tr, name)
			if err != nil {
				return false, err
			}
			skipping := name == startTable && startLabel != ""
			// The streams of tables dropped under this name (records.go)
			// come last, and are listed only for a TableName: the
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
			// With several cells the start stream may be in another one
			// (placement.go).
			found := !skipping || probe != nil
			for i := len(ss) - 1; i >= 0 && len(out) < limit; i-- {
				x := ss[i]
				if skipping {
					here := x.Label == startLabel
					switch {
					case probe == nil:
						skipping, found = !here, found || here
						continue
					case here:
						probe.found.Store(true)
						continue
					case x.Label > startLabel:
						continue
					}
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
		for len(out) < limit {
			names, more, err := s.cat.ListNames(tr, after, 100)
			if err != nil {
				return nil, err
			}
			for _, n := range names {
				if _, err := add(n); err != nil {
					return nil, err
				}
				if len(out) == limit {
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
	res := &api.ListStreamsOutput{Streams: make([]api.Stream, 0, len(entries))}
	for _, e := range entries {
		res.Streams = append(res.Streams, api.Stream{StreamArn: api.Ptr(s.StreamARN(e.table, e.label)), TableName: api.Ptr(e.table), StreamLabel: api.Ptr(e.label)})
	}
	if len(entries) == limit {
		res.LastEvaluatedStreamArn = res.Streams[limit-1].StreamArn
	}
	return res, nil
}

// ---- DescribeStream

// The bounds of a ShardId in the service's API model.
const (
	minShardID = 28
	maxShardID = 65
)

// checkLength adds a fault for a string outside its length bounds, counted
// in characters.
func checkLength(c *protocol.Constraints, v *string, member string, least, most int) {
	if v == nil {
		return
	}
	switch n := utf8.RuneCountInString(*v); {
	case n < least:
		c.At(member, protocol.MinLength(least))
	case n > most:
		c.At(member, protocol.MaxLength(most))
	}
}

// checkDescribe checks the members of a DescribeStream in the service's order
// (ExtendDB suite, tests/test_describe_stream_shard_filter.py): the StreamArn
// when it is absent or empty, a filter without Type, the constraints of the
// API model, a filter beside a start shard, a filter without ShardId, and
// Limit's upper bound, which a filter lifts. The two incomplete filters are
// server errors, as measured on the service.
func checkDescribe(in *api.DescribeStreamInput) error {
	if in.StreamArn == nil || *in.StreamArn == "" {
		return validation(MsgInvalidStreamArn)
	}
	f := in.ShardFilter
	if f != nil && f.Type == nil {
		return &protocol.Error{Type: protocol.NSCoralService + "InternalFailure", Status: http.StatusInternalServerError}
	}
	var c protocol.Constraints
	checkLength(&c, in.ExclusiveStartShardId, "exclusiveStartShardId", minShardID, maxShardID)
	if f != nil {
		checkLength(&c, f.ShardId, "shardFilter.shardId", minShardID, maxShardID)
		if *f.Type != api.ShardFilterTypeChildShards {
			c.At("shardFilter.type", protocol.Enum(string(api.ShardFilterTypeChildShards)))
		}
	}
	if in.Limit != nil && *in.Limit < 1 {
		c.At("limit", protocol.AtLeast(1))
	}
	if err := c.Err(); err != nil {
		return err
	}
	switch {
	case f != nil && in.ExclusiveStartShardId != nil:
		return validation(MsgShardFilterAndStart)
	case f != nil && f.ShardId == nil:
		return protocol.NewInternalServerError("Internal server error")
	case f == nil && in.Limit != nil && *in.Limit > MaxDescribeLimit:
		return validation(MsgDescribeLimitMax)
	}
	return nil
}

// shardRow is a shard of a DescribeStream before its page is cut.
type shardRow struct {
	id    string
	g     *Gen
	index int
}

// shardRows lists the shards of a stream in ShardId order.
func shardRows(stream *Stream) []shardRow {
	var rows []shardRow
	for _, g := range stream.Gens {
		for i := 0; i < g.Shards; i++ {
			rows = append(rows, shardRow{ShardID(g, i), g, i})
		}
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].id < rows[j].id })
	return rows
}

// parentID is the ShardId of the parent of a shard, "" without one (or when
// its generation has expired).
func (r shardRow) parentID(stream *Stream) string {
	p := stream.Gen(r.g.Parent)
	if p == nil {
		return ""
	}
	return ShardID(p, r.index%p.Shards)
}

// DescribeStream describes a stream and its shards (generations in order,
// shards by index): StartingSequenceNumber is the generation's start
// boundary, EndingSequenceNumber the last record of a closed shard
// (shardEnd), ParentShardId the shard a split replaced.
func (s *Service) DescribeStream(ctx context.Context, in *api.DescribeStreamInput) (*api.DescribeStreamOutput, error) {
	if err := checkDescribe(in); err != nil {
		return nil, err
	}
	limit := MaxDescribeLimit
	if in.Limit != nil {
		limit = min(limit, int(*in.Limit))
	}
	arn := *in.StreamArn
	if err := s.checkARNShape(arn, true); err != nil {
		return nil, err
	}
	return fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (*api.DescribeStreamOutput, error) {
		r, err := s.resolve(tr, arn)
		if err != nil {
			return nil, err
		}
		if r.stream == nil {
			return nil, streamNotFound(arn)
		}
		t, stream := r.t, r.stream
		rows := shardRows(stream)
		switch {
		case in.ShardFilter != nil:
			parent := *in.ShardFilter.ShardId
			if _, _, ok := stream.FindShard(parent); !ok {
				return nil, protocol404(MsgShardDoesNotExist)
			}
			rows = slices.DeleteFunc(rows, func(row shardRow) bool { return row.parentID(stream) != parent })
		case in.ExclusiveStartShardId != nil:
			start := *in.ExclusiveStartShardId
			rows = rows[sort.Search(len(rows), func(i int) bool { return rows[i].id > start }):]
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
		if len(rows) > limit {
			rows = rows[:limit]
			desc.LastEvaluatedShardId = api.Ptr(rows[limit-1].id)
		}
		b, err := s.store.readBounds(tr, t.ID)
		if err != nil {
			return nil, err
		}
		ends := make([]func() (*keys.Versionstamp, error), len(rows))
		for i, row := range rows {
			if row.g.Closed {
				ends[i] = s.shardEnd(tr, t.ID, r.st.recPrefix(t), row.g, row.index, b[row.g.Num])
			}
		}
		desc.Shards = make([]api.Shard, len(rows))
		for i, row := range rows {
			sh := api.Shard{ShardId: api.Ptr(row.id)}
			if start := b[row.g.Num][boundStart]; start != nil {
				sh.SequenceNumberRange = &api.SequenceNumberRange{StartingSequenceNumber: api.Ptr(FormatSeq(row.g.expose(*start)))}
				if ends[i] != nil {
					end, err := ends[i]()
					if err != nil {
						return nil, err
					}
					if end != nil {
						sh.SequenceNumberRange.EndingSequenceNumber = api.Ptr(FormatSeq(row.g.expose(*end)))
					}
				}
			}
			if p := row.parentID(stream); p != "" {
				sh.ParentShardId = api.Ptr(p)
			}
			desc.Shards[i] = sh
		}
		return &api.DescribeStreamOutput{StreamDescription: desc}, nil
	})
}

// shardEnd starts reading the end of a closed shard and returns how to get
// it: the versionstamp of its last record, or its start boundary when it never
// held any (ExtendDB suite, tests/python/test_stream_disable.py). A shard the
// purge has emptied still ends at its last record, the one just before its
// trim point.
func (s *Service) shardEnd(tr fdb.ReadTransaction, tableID string, prefix []byte, g *Gen, shard int, b [2]*keys.Versionstamp) func() (*keys.Versionstamp, error) {
	begin, end := keys.StreamShardRange(prefix, g.Num, uint64(shard))
	last := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(begin), End: fdb.Key(end)}, fdb.RangeOptions{Limit: 1, Reverse: true})
	trim := tr.Get(s.store.trimKey(tableID, g.Num, shard))
	return func() (*keys.Versionstamp, error) {
		kvs, err := last.GetSliceWithError()
		if err != nil {
			return nil, err
		}
		if len(kvs) > 0 {
			_, _, vs, _, err := keys.DecodeStreamKey(prefix, kvs[0].Key)
			return &vs, err
		}
		v, err := trim.Get()
		if err != nil {
			return nil, err
		}
		if len(v) == keys.VersionstampLen {
			var vs keys.Versionstamp
			copy(vs[:], v)
			if vs, ok := prevVS(vs); ok {
				return &vs, nil
			}
		}
		return b[boundStart], nil
	}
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
	IterTimestamp   = "AT_TIMESTAMP"
)

// latestVS is a versionstamp after every record committed at or before
// read version rv.
func latestVS(rv int64) keys.Versionstamp {
	var vs keys.Versionstamp
	binary.BigEndian.PutUint64(vs[:8], uint64(rv))
	vs[8], vs[9], vs[10], vs[11] = 0xFF, 0xFF, 0xFF, 0xFF
	return vs
}

// futureBuffer is how far in the future the Timestamp of an AT_TIMESTAMP
// iterator may be ("about a second" in ExtendDB's measurements: half a second
// is accepted, five seconds are not).
const futureBuffer = time.Second

// checkIterator checks the members of a GetShardIterator in the service's
// order (ExtendDB suite, tests/test_streams_at_timestamp.py and
// tests/test_streams_sequence_number_form.py): the StreamArn when it is absent
// or empty, the constraints of the API model, then what goes with the type. A
// SequenceNumber beside TRIM_HORIZON or LATEST, and the form of the number,
// come after the shard is found.
func (s *Service) checkIterator(in *api.GetShardIteratorInput) error {
	if in.StreamArn == nil || *in.StreamArn == "" {
		return validation(MsgInvalidStreamArn)
	}
	var c protocol.Constraints
	checkLength(&c, in.SequenceNumber, "sequenceNumber", 21, 40)
	const notNull = "Member must not be null"
	if in.ShardIteratorType == nil {
		c.At("shardIteratorType", notNull)
	} else {
		types := []string{IterAfter, IterLatest, IterTimestamp, IterAt, IterTrimHorizon}
		if !slices.Contains(types, string(*in.ShardIteratorType)) {
			c.At("shardIteratorType", protocol.Enum(types...))
		}
	}
	if in.ShardId == nil {
		c.At("shardId", notNull)
	}
	checkLength(&c, in.ShardId, "shardId", minShardID, maxShardID)
	if err := c.Err(); err != nil {
		return err
	}
	switch typ := string(*in.ShardIteratorType); typ {
	case IterTimestamp:
		switch {
		case in.Timestamp == nil || in.Timestamp.UnixMilli() <= 0:
			return validation(MsgTimestampMissing)
		case in.SequenceNumber != nil:
			return validation(MsgSeqNotAllowed)
		case in.Timestamp.After(s.cfg.Now().Add(futureBuffer)):
			return validation(MsgTimestampFuture)
		}
	default:
		switch {
		case (typ == IterAt || typ == IterAfter) && in.SequenceNumber == nil:
			return validation(MsgSeqMissing)
		case in.Timestamp != nil:
			return validation(MsgTimestampNotAllowed)
		}
	}
	return nil
}

// GetShardIterator returns an iterator on a shard.
func (s *Service) GetShardIterator(ctx context.Context, in *api.GetShardIteratorInput) (*api.GetShardIteratorOutput, error) {
	if err := s.checkIterator(in); err != nil {
		return nil, err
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
		b, err := s.store.readBounds(tr, r.t.ID)
		if err != nil {
			return position{}, err
		}
		prefix := r.st.recPrefix(r.t)
		switch typ := string(*in.ShardIteratorType); typ {
		case IterTrimHorizon, IterLatest:
			if in.SequenceNumber != nil {
				return position{}, validation(MsgSeqNotAllowed)
			}
			p.VS = trim
			if typ == IterLatest {
				err = p.atEnd(tr, g, b)
			}
		case IterTimestamp:
			rec, _, err := s.firstSince(tr, prefix, g.Num, shard, in.Timestamp.UnixMilli())
			if err != nil {
				return position{}, err
			}
			if rec == nil {
				return p, p.atEnd(tr, g, b)
			}
			p.VS = rec.vs
		default:
			seq, ok := ParseSeq(*in.SequenceNumber)
			if !ok {
				return position{}, validation(MsgSeqNotInShard)
			}
			if err := s.seek(tr, prefix, &p, g, b[g.Num], seq, typ == IterAfter); err != nil {
				return position{}, err
			}
			if trimmedAt(p, trim) {
				return position{}, trimmed()
			}
		}
		return p, err
	})
	if err != nil {
		return nil, err
	}
	p.IssuedMs = s.cfg.Now().UnixMilli()
	return &api.GetShardIteratorOutput{ShardIterator: api.Ptr(encodeIterator(key, arn, p))}, nil
}

// atEnd moves p after every record of its shard committed so far.
func (p *position) atEnd(tr fdb.ReadTransaction, g *Gen, b bounds) error {
	p.After = true
	// After the end of a closed shard: no record. (The same as the read
	// version in one cell; a generation copied from another cluster by a move
	// holds that cluster's versionstamps, unrelated to this read version.)
	if end := b[g.Num][boundEnd]; g.Closed && end != nil {
		p.VS = *end
		return nil
	}
	rv, err := tr.GetReadVersion().Get()
	p.VS = latestVS(rv)
	return err
}

// seek moves p to a sequence number. One below the shard's start reads from
// its first record. On a closed shard, a number past the end is the last
// record for AT_SEQUENCE_NUMBER and nothing for AFTER_SEQUENCE_NUMBER
// (ExtendDB suite, tests/test_streams_closed_shard.py and
// tests/test_streams_sequence_number_form.py; DynamoDB Local refuses all
// three).
func (s *Service) seek(tr fdb.ReadTransaction, prefix []byte, p *position, g *Gen, b [2]*keys.Versionstamp, seq keys.Versionstamp, after bool) error {
	vs, ok := g.stored(seq)
	if start := b[boundStart]; start != nil && (!ok || bytes.Compare(vs[:], start[:]) < 0) {
		p.VS = *start
		return nil
	}
	if !ok {
		return nil
	}
	p.VS, p.After = vs, after
	if !g.Closed || after {
		return nil
	}
	begin, end := keys.StreamShardRange(prefix, g.Num, uint64(p.Shard))
	last, err := lastRecord(tr, prefix, begin, end)
	if err != nil || last == nil {
		return err
	}
	if bytes.Compare(vs[:], last.vs[:]) > 0 {
		p.VS = last.vs
	}
	return nil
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

// prevVS returns vs-1 (false on underflow).
func prevVS(vs keys.Versionstamp) (keys.Versionstamp, bool) {
	for i := len(vs) - 1; i >= 0; i-- {
		vs[i]--
		if vs[i] != 0xFF {
			return vs, true
		}
	}
	return vs, false
}

// ---- GetRecords

// openIterator checks and decodes the iterator of a GetRecords. The service
// reads the iterator before the other members (ExtendDB suite,
// tests/test_streams_sequence_number_form.py): one it did not issue is refused
// whatever its length and the Limit, and an iterator that starts with a stream
// ARN of another account is denied without a look at the rest.
func (s *Service) openIterator(ctx context.Context, key []byte, in *api.GetRecordsInput) (string, position, error) {
	if in.ShardIterator == nil {
		return "", position{}, validation(MsgInvalidShardIterator)
	}
	arn, p, ok := decodeIterator(key, *in.ShardIterator)
	if !ok {
		if s.foreignARN(*in.ShardIterator) {
			return "", p, protocol.NewAccessDeniedException(catalog.MsgAccessDenied)
		}
		// Issued by the cell a moved table came from (migrate.go)?
		if arn, p, ok = s.decodeForeign(ctx, *in.ShardIterator); !ok {
			return "", p, validation(MsgInvalidShardIterator)
		}
	}
	var c protocol.Constraints
	if in.Limit != nil && *in.Limit < 1 {
		c.At("limit", protocol.AtLeast(1))
	}
	checkLength(&c, in.ShardIterator, "shardIterator", 1, MaxIteratorLen)
	return arn, p, c.Err()
}

// GetRecords reads records of a shard from an iterator, in sequence order: at
// most Limit records, up to the one that brings the page to 512 KB
// (Record.pageBytes). NextShardIterator is omitted once a closed shard has
// been read to its end.
func (s *Service) GetRecords(ctx context.Context, in *api.GetRecordsInput) (*api.GetRecordsOutput, error) {
	key, err := s.store.signingKey(ctx, s.db)
	if err != nil {
		return nil, err
	}
	arn, p, err := s.openIterator(ctx, key, in)
	if err != nil {
		return nil, err
	}
	limit := MaxRecordsLimit
	if in.Limit != nil {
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
			return page{}, protocol404(MsgStreamDoesNotExist)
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

// readShard reads up to limit whole records (PageBytes, MaxRecordsBytes)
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
		total int // stored bytes
		page  int // Record.pageBytes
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
		page += rec.pageBytes()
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
			if !ok || len(recs) >= limit || total >= MaxRecordsBytes || page >= PageBytes {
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
