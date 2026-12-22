package main

import (
	"context"
	"flag"
	"fmt"
	"time"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/throttle"
)

// Throttling flags (package throttle, internal/server/throttle.go):
//
//	-throttle on|off          RCU/WCU throttling (default on, as the real
//	                          service; scripts/dev-serve passes off to stay
//	                          comparable with DynamoDB Local)
//	-throttle-burst 300s      unused capacity a bucket keeps
//	-throttle-heartbeat 1s    pod heartbeat and share recomputation period
var (
	throttleMode      = onOff(true)
	throttleBurst     = time.Duration(capacity.DefaultBurstSeconds) * time.Second
	throttleHeartbeat = throttle.DefaultHeartbeat
)

func init() {
	flag.Var(&throttleMode, "throttle", "RCU/WCU throttling `mode` of provisioned and on-demand tables: on or off")
	flag.DurationVar(&throttleBurst, "throttle-burst", throttleBurst, "unused capacity kept by each throttling bucket (DynamoDB: 300 s)")
	flag.DurationVar(&throttleHeartbeat, "throttle-heartbeat", throttleHeartbeat, "period of the API pod heartbeat that shares throughput between pods")
}

// throttleConfig is server.Config.Throttle: nil when throttling is off or
// the process does not serve the API (a worker-only pod takes no share).
func throttleConfig(ctx context.Context, api bool) *throttle.Config {
	if !bool(throttleMode) || !api {
		return nil
	}
	return &throttle.Config{BurstSeconds: throttleBurst.Seconds(), Heartbeat: throttleHeartbeat, Context: ctx}
}

type onOff bool

func (v *onOff) String() string {
	if *v {
		return "on"
	}
	return "off"
}

func (v *onOff) Set(s string) error {
	switch s {
	case "on", "true":
		*v = true
	case "off", "false":
		*v = false
	default:
		return fmt.Errorf("want on or off, got %q", s)
	}
	return nil
}
