package main

import (
	"flag"
	"time"

	"github.com/qneyrat/dynafdb/internal/streams"
)

// DynamoDB Streams flags (package streams, server.Config.Streams). The
// defaults are the package's (zero values): 4 shards per new stream, 256
// at most, 24 h retention, splits above 60 000 records per shard and per
// minute. test/streams/soak.sh lowers the threshold and the retention to
// see splits and purges within minutes.
//
//	-stream-shards           shards of the first generation of a new stream (4)
//	-stream-max-shards       bound reached by automatic splits (256)
//	-stream-retention        how long records stay readable (24h)
//	-stream-split-threshold  records per shard per minute above which the purge job splits (60000; negative: never)
var streamFlags struct {
	shards, maxShards int
	retention         time.Duration
	splitThreshold    int64
}

func init() {
	flag.IntVar(&streamFlags.shards, "stream-shards", 0, "shards of the first generation of a new stream (0: 4)")
	flag.IntVar(&streamFlags.maxShards, "stream-max-shards", 0, "shard count automatic splits stop at (0: 256)")
	flag.DurationVar(&streamFlags.retention, "stream-retention", 0, "how long stream records stay readable (0: 24h)")
	flag.Int64Var(&streamFlags.splitThreshold, "stream-split-threshold", 0, "records per shard and per minute above which a stream splits (0: 60000; negative: no automatic split)")
}

func streamsConfig() streams.Config {
	return streams.Config{Shards: streamFlags.shards, MaxShards: streamFlags.maxShards,
		Retention: streamFlags.retention, SplitThreshold: streamFlags.splitThreshold}
}
