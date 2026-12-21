package main

import (
	"flag"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// -fdb-retry-budget: how long a request keeps retrying FoundationDB
// transactions (conflicts on hot keys, timeouts) before it answers 503
// ServiceUnavailable (server.RetryExhausted). The server sets one deadline
// per request (fdbx.WithRetryDeadline); background jobs get the same
// budget per transaction loop.
func init() {
	flag.DurationVar(&fdbx.DefaultRetryBudget, "fdb-retry-budget", fdbx.DefaultRetryBudget,
		"how long a request retries contended or timed out FoundationDB transactions before answering 503")
}
