// Command lb is a small round-robin HTTP load balancer for local
// multi-process runs (scripts/dev-cluster): each request goes to the next
// healthy backend. The Host header is kept, so SigV4 signatures stay
// valid. GET /__lb/stats returns the requests sent to each backend (JSON).
// Development only: in Kubernetes the Service balances connections.
//
//	lb -listen :8040 http://127.0.0.1:8041 http://127.0.0.1:8042
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"
)

type backend struct {
	url      *url.URL
	healthy  atomic.Bool
	requests atomic.Int64
	errors   atomic.Int64
}

type balancer struct {
	backends []*backend
	next     atomic.Uint64
	proxy    *httputil.ReverseProxy
}

type ctxKey struct{}

// pick returns the next healthy backend, or any backend when none is
// healthy (the request then fails like it would without the balancer).
func (b *balancer) pick() *backend {
	n := uint64(len(b.backends))
	start := b.next.Add(1)
	for i := range n {
		be := b.backends[(start+i)%n]
		if be.healthy.Load() {
			return be
		}
	}
	return b.backends[start%n]
}

func (b *balancer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && r.URL.Path == "/__lb/stats" {
		type stat struct {
			URL      string `json:"url"`
			Healthy  bool   `json:"healthy"`
			Requests int64  `json:"requests"`
			Errors   int64  `json:"errors"`
		}
		out := make([]stat, len(b.backends))
		for i, be := range b.backends {
			out[i] = stat{be.url.String(), be.healthy.Load(), be.requests.Load(), be.errors.Load()}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
		return
	}
	be := b.pick()
	be.requests.Add(1)
	b.proxy.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, be)))
}

func (b *balancer) check(ctx context.Context, every time.Duration) {
	c := &http.Client{Timeout: time.Second}
	for {
		for _, be := range b.backends {
			resp, err := c.Get(be.url.String() + "/")
			ok := err == nil
			if resp != nil {
				_ = resp.Body.Close()
			}
			if was := be.healthy.Swap(ok); was != ok {
				log.Printf("lb: backend %s healthy=%v", be.url, ok)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}

func main() {
	listen := flag.String("listen", ":8040", "listen address")
	every := flag.Duration("check-every", 500*time.Millisecond, "health check period (GET / on each backend)")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: lb [-listen addr] backend-url...")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}
	b := &balancer{}
	for _, a := range flag.Args() {
		u, err := url.Parse(a)
		if err != nil || u.Host == "" {
			log.Fatalf("lb: bad backend %q", a)
		}
		be := &backend{url: u}
		be.healthy.Store(true)
		b.backends = append(b.backends, be)
	}
	tr := &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        4096,
		MaxIdleConnsPerHost: 1024,
		IdleConnTimeout:     90 * time.Second,
	}
	b.proxy = &httputil.ReverseProxy{
		Transport: tr,
		Rewrite: func(pr *httputil.ProxyRequest) {
			be := pr.In.Context().Value(ctxKey{}).(*backend)
			pr.Out.URL.Scheme = be.url.Scheme
			pr.Out.URL.Host = be.url.Host
			pr.Out.Host = pr.In.Host // signed by SigV4
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			be := r.Context().Value(ctxKey{}).(*backend)
			be.errors.Add(1)
			if !errors.Is(err, context.Canceled) {
				log.Printf("lb: %s: %v", be.url, err)
			}
			w.WriteHeader(http.StatusBadGateway)
		},
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go b.check(ctx, *every)
	hs := &http.Server{Addr: *listen, Handler: b, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = hs.Shutdown(sctx)
	}()
	log.Printf("lb: listening on %s, %d backends", *listen, len(b.backends))
	if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
