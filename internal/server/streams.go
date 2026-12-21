package server

import (
	"context"

	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/streams"
)

// DynamoDB Streams (package streams): the stream records hook (last of the
// mutation hooks), the catalog hook that opens and closes shard
// generations when UpdateTable or CreateTable changes the stream, the four
// DynamoDB Streams operations and the purge job (24 h retention,
// automatic splits).
func init() {
	RegisterFeature(Feature{Name: "streams", Order: OrderStreams, Setup: func(s *Server) error {
		svc, err := streams.New(context.Background(), s.Catalog, s.Config.Streams)
		if err != nil {
			return err
		}
		s.Engine.AddHook(svc.Hook())
		s.Catalog.SetStreamHooks(svc.CatalogHooks())
		s.HandleStreams("ListStreams", protocol.Typed(svc.ListStreams))
		s.HandleStreams("DescribeStream", protocol.Typed(svc.DescribeStream))
		s.HandleStreams("GetShardIterator", protocol.Typed(svc.GetShardIterator))
		s.HandleStreams("GetRecords", protocol.Typed(svc.GetRecords))
		s.Jobs.Register(streams.KindPurge, svc.PurgeHandler())
		s.Jobs.Schedule(jobs.Schedule{Kind: streams.KindPurge, Every: streams.PurgeEvery})
		return nil
	}})
}
