package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/qneyrat/dynafdb/internal/audit"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
)

// Security of the API listener (docs/ops.md, « Authentification et
// secrets »):
//
//	-auth sigv4              the default. none and signed accept anyone:
//	                         refused on another address than loopback
//	                         without -insecure
//	-master-key-file         keys that encrypt the access keys' secrets in
//	                         FoundationDB (default $DYNAFDB_MASTER_KEYS)
//	-tls-cert, -tls-key      serve HTTPS; the files are read again when
//	                         they change (certificate renewal)
//	-max-inflight-body-bytes request bodies held at once
//	-max-connections         connections open at once
//	-audit-log               stdout, stderr or off
//	-s3-buckets              buckets clients may export to and import from
var securityFlags struct {
	insecure         bool
	masterKeyFile    string
	tlsCert, tlsKey  string
	maxInflightBytes int64
	maxConns         int
	auditLog         string
}

func init() {
	flag.BoolVar(&securityFlags.insecure, "insecure", false, "allow -auth none or signed (anyone may do everything) on an address other than loopback: development only")
	flag.StringVar(&securityFlags.masterKeyFile, "master-key-file", "", "file of the master keys that encrypt the access keys' secrets, one \"<id> <base64 of 32 bytes>\" per line, the first one encrypts (default $"+catalog.EnvMasterKeys+")")
	flag.StringVar(&securityFlags.tlsCert, "tls-cert", "", "certificate file (PEM, with its chain): serve the API over HTTPS")
	flag.StringVar(&securityFlags.tlsKey, "tls-key", "", "private key file of -tls-cert")
	flag.Int64Var(&securityFlags.maxInflightBytes, "max-inflight-body-bytes", 256<<20, "request bodies held in memory at once, all requests together; over it: 503, which the SDKs retry (0: no limit)")
	flag.IntVar(&securityFlags.maxConns, "max-connections", 10000, "client connections open at once; the next ones wait (0: no limit)")
	flag.StringVar(&securityFlags.auditLog, "audit-log", "stdout", "where the audit log goes (JSON lines: table and backup operations, refusals, authentication failures): stdout, stderr or off")
}

// checkAuth refuses to serve anyone by mistake.
func checkAuth(auth, listen string, api, insecure bool) error {
	if !api || auth == server.AuthSigV4 || insecure {
		return nil
	}
	host, _, err := net.SplitHostPort(listen)
	if err != nil {
		return fmt.Errorf("-listen: %w", err)
	}
	if ip := net.ParseIP(host); host == "localhost" || ip != nil && ip.IsLoopback() {
		return nil
	}
	return fmt.Errorf("-auth %s lets anyone who reaches %s do everything: use -auth sigv4, listen on 127.0.0.1, or pass -insecure (development)", auth, listen)
}

// securityConfig is what the flags above give the servers.
type securityConfig struct {
	keyring *catalog.Keyring
	edge    protocol.Edge
}

func resolveSecurity(log *slog.Logger, auth, listen string, api bool) (securityConfig, error) {
	var c securityConfig
	if err := checkAuth(auth, listen, api, securityFlags.insecure); err != nil {
		return c, err
	}
	if (securityFlags.tlsCert == "") != (securityFlags.tlsKey == "") {
		return c, errors.New("-tls-cert and -tls-key go together")
	}
	var err error
	if c.keyring, err = catalog.LoadKeyring(securityFlags.masterKeyFile); err != nil {
		return c, fmt.Errorf("-master-key-file: %w", err)
	}
	if api && auth == server.AuthSigV4 {
		if c.keyring == nil {
			log.Warn("no -master-key-file: the secrets of the access keys are read and stored in clear in FoundationDB")
		}
		if securityFlags.tlsCert == "" {
			log.Info("the API is served over HTTP: requests are signed, not encrypted; terminate TLS in front or set -tls-cert")
		}
	}
	c.edge.MaxInflightBytes = securityFlags.maxInflightBytes
	var w io.Writer
	switch securityFlags.auditLog {
	case "stdout":
		w = os.Stdout
	case "stderr":
		w = os.Stderr
	case "off":
	default:
		return c, fmt.Errorf("unknown -audit-log %q (stdout, stderr or off)", securityFlags.auditLog)
	}
	if w != nil {
		c.edge.Audit = audit.New(w)
	}
	return c, nil
}

// serveAPI listens on hs.Addr and serves until Shutdown.
func serveAPI(hs *http.Server) error {
	ln, err := net.Listen("tcp", hs.Addr)
	if err != nil {
		return err
	}
	if n := securityFlags.maxConns; n > 0 {
		ln = &limitListener{Listener: ln, slots: make(chan struct{}, n), done: make(chan struct{})}
	}
	if securityFlags.tlsCert == "" {
		return hs.Serve(ln)
	}
	r := &certReloader{cert: securityFlags.tlsCert, key: securityFlags.tlsKey}
	if _, err := r.get(nil); err != nil {
		_ = ln.Close()
		return err
	}
	hs.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: r.get}
	return hs.ServeTLS(ln, "", "")
}

// certReloader reads the certificate again when it is older than
// certCheckEvery. A pair that does not load (a renewal half written) keeps
// the previous one.
type certReloader struct {
	cert, key string

	mu      sync.Mutex
	cur     *tls.Certificate
	checked time.Time
}

const certCheckEvery = 30 * time.Second

func (r *certReloader) get(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cur != nil && time.Since(r.checked) < certCheckEvery {
		return r.cur, nil
	}
	r.checked = time.Now()
	c, err := tls.LoadX509KeyPair(r.cert, r.key)
	if err != nil {
		if r.cur == nil {
			return nil, fmt.Errorf("-tls-cert: %w", err)
		}
		slog.Error("the TLS certificate cannot be read again: the previous one stays in use", "err", err)
		return r.cur, nil
	}
	r.cur = &c
	return r.cur, nil
}

// limitListener bounds the connections accepted and not yet closed.
type limitListener struct {
	net.Listener
	slots chan struct{}
	done  chan struct{}
	once  sync.Once
}

func (l *limitListener) Accept() (net.Conn, error) {
	select {
	case l.slots <- struct{}{}:
	case <-l.done:
		return nil, net.ErrClosed
	}
	c, err := l.Listener.Accept()
	if err != nil {
		<-l.slots
		return nil, err
	}
	return &limitConn{Conn: c, release: func() { <-l.slots }}, nil
}

func (l *limitListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return l.Listener.Close()
}

type limitConn struct {
	net.Conn
	once    sync.Once
	release func()
}

func (c *limitConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}

// warnExperimental says which parts of this configuration v1 does not
// support in production (docs/05-release-v1.md).
func warnExperimental(ctx context.Context, log *slog.Logger) {
	for name, on := range map[string]bool{"-cells": *cellsFlag != "", "-peer-regions": regionsEnabled(), "-mrsc-cell": *mrscCell != ""} {
		if on {
			log.WarnContext(ctx, "experimental feature, not supported in production", "flag", name)
		}
	}
}
