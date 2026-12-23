package main

import (
	"flag"
	"fmt"
	"net/http"
	"time"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// HTTP timeouts of the API listener (-listen, with or without -cells) and
// of the admin listener (-admin-listen), against slow or idle clients
// holding connections:
//
//	-http-read-timeout   whole request, headers and body (default 1 min)
//	-http-write-timeout  API only: from the end of the request headers to
//	                     the end of the response, so body read and handler
//	                     included (default 2 min)
//	-http-idle-timeout   idle keep-alive connection (default 2 min, above
//	                     the SDKs' own idle timeouts: 90 s in aws-sdk-go-v2)
//
// 0 disables each. The headers must arrive within 10 s whatever the flags.
//
// The write timeout cuts a response silently (the client sees a closed
// connection), so it must exceed the longest legitimate request. A request
// is bounded by -fdb-retry-budget (one deadline per request; with -cells the
// router waits a table move out within one budget, then the cell gets its
// own), plus the reading of its body: the floor is -http-read-timeout +
// 3 × -fdb-retry-budget. Left at its default, the write timeout is raised
// to that floor; set explicitly below it, startup fails. Nothing streams:
// every response, a Scan or GetRecords page included, is built before it
// is written. The admin listener has no write timeout: /debug/pprof/profile
// and trace run for the requested seconds, and pprof refuses a duration
// above the write timeout.
var httpFlags struct {
	read, write, idle time.Duration
}

const readHeaderTimeout = 10 * time.Second

func init() {
	flag.DurationVar(&httpFlags.read, "http-read-timeout", time.Minute, "API and admin listeners: longest read of a request, headers and body (0: no limit)")
	flag.DurationVar(&httpFlags.write, "http-write-timeout", 2*time.Minute, "API listener: longest time from the end of the request headers to the end of the response (0: no limit; at least -http-read-timeout + 3 × -fdb-retry-budget)")
	flag.DurationVar(&httpFlags.idle, "http-idle-timeout", 2*time.Minute, "API and admin listeners: how long an idle keep-alive connection stays open (0: no limit)")
}

// writeTimeout returns the write timeout of the API listener: write, or the
// floor read + 3 × budget when write is lower and was not set explicitly.
func writeTimeout(write, read, budget time.Duration, explicit bool) (time.Duration, error) {
	if write <= 0 {
		return 0, nil
	}
	floor := read + 3*budget
	if write >= floor {
		return write, nil
	}
	if explicit {
		return 0, fmt.Errorf("-http-write-timeout %v is below -http-read-timeout + 3 × -fdb-retry-budget (%v): long requests would be cut; raise it or set 0", write, floor)
	}
	return floor, nil
}

// flagSet reports whether the flag name was given on the command line.
func flagSet(name string) (set bool) {
	flag.Visit(func(f *flag.Flag) { set = set || f.Name == name })
	return set
}

// idleTimeout maps the flag to http.Server.IdleTimeout, where 0 means
// ReadTimeout: -http-idle-timeout 0 means no limit.
func idleTimeout() time.Duration {
	if httpFlags.idle <= 0 {
		return -1
	}
	return httpFlags.idle
}

// resolveHTTPFlags checks the timeouts and sets the effective write
// timeout; run calls it right after flag.Parse.
func resolveHTTPFlags() error {
	wt, err := writeTimeout(httpFlags.write, httpFlags.read, fdbx.DefaultRetryBudget, flagSet("http-write-timeout"))
	if err != nil {
		return err
	}
	httpFlags.write = wt
	return nil
}

// apiServer is the http.Server of the API listener (after resolveHTTPFlags).
func apiServer(addr string, h http.Handler) *http.Server {
	return &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout: httpFlags.read, WriteTimeout: httpFlags.write, IdleTimeout: idleTimeout()}
}

// adminServer is the http.Server of the admin listener: no write timeout
// (pprof profiles).
func adminServer(h http.Handler) *http.Server {
	return &http.Server{Handler: h, ReadHeaderTimeout: readHeaderTimeout, ReadTimeout: httpFlags.read, IdleTimeout: idleTimeout()}
}
