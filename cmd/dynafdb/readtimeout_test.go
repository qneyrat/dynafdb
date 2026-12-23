package main

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestReadTimeoutSparesHandler: -http-read-timeout (http.Server.ReadTimeout)
// bounds the reading of a request but not the handler: net/http lifts the
// connection's read deadline when it starts its background read after the
// body, so a handler that runs past the timeout, after reading its body or
// without one (a pprof profile), keeps a live context and answers; a body
// that arrives too slowly fails.
func TestReadTimeoutSparesHandler(t *testing.T) {
	old := httpFlags.read
	defer func() { httpFlags.read = old }()
	httpFlags.read = 200 * time.Millisecond

	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.ReadAll(r.Body); err != nil {
			http.Error(w, "body: "+err.Error(), http.StatusBadRequest)
			return
		}
		select {
		case <-r.Context().Done():
			http.Error(w, "context cancelled", http.StatusServiceUnavailable)
		case <-time.After(600 * time.Millisecond):
			io.WriteString(w, "ok")
		}
	})
	for name, srv := range map[string]*http.Server{"api": apiServer("", h), "admin": adminServer(h)} {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go srv.Serve(ln)
		url := "http://" + ln.Addr().String() + "/"
		for _, c := range []struct {
			what   string
			method string
			body   io.Reader
		}{
			{"with a body", "POST", bytes.NewReader([]byte(`{"a":1}`))},
			{"without a body", "GET", nil},
		} {
			req, _ := http.NewRequest(c.method, url, c.body)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Errorf("%s, %s: %v", name, c.what, err)
				continue
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != 200 || string(b) != "ok" {
				t.Errorf("%s, %s: handler past the read timeout got %d %q, want 200 ok", name, c.what, resp.StatusCode, b)
			}
		}
		// A body that stalls past the read timeout is cut.
		conn, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		io.WriteString(conn, "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabc")
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		got, _ := io.ReadAll(conn)
		conn.Close()
		if !strings.Contains(string(got), " 400 ") || !strings.Contains(string(got), "timeout") {
			t.Errorf("%s, slow body: got %q, want 400 with a timeout", name, got)
		}
		srv.Close()
	}
}
