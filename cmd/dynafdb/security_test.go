package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCheckAuth(t *testing.T) {
	for _, c := range []struct {
		auth, listen  string
		api, insecure bool
		ok            bool
	}{
		{"sigv4", ":8000", true, false, true},
		{"none", ":8000", true, false, false},
		{"none", "0.0.0.0:8000", true, false, false},
		{"none", "10.0.0.1:8000", true, false, false},
		{"none", "[::]:8000", true, false, false},
		{"signed", ":8000", true, false, false},
		{"none", ":8000", true, true, true},
		{"none", "127.0.0.1:8000", true, false, true},
		{"none", "[::1]:8000", true, false, true},
		{"none", "localhost:8000", true, false, true},
		{"none", ":8000", false, false, true}, // worker: nothing listens
	} {
		if err := checkAuth(c.auth, c.listen, c.api, c.insecure); (err == nil) != c.ok {
			t.Errorf("%+v: %v", c, err)
		}
	}
}

func writeCert(t *testing.T, dir string, serial int64) (cert, key string) {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), DNSNames: []string{"localhost"}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	kb, err := x509.MarshalECPrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	cert, key = filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	for p, b := range map[string]*pem.Block{cert: {Type: "CERTIFICATE", Bytes: der}, key: {Type: "EC PRIVATE KEY", Bytes: kb}} {
		if err := os.WriteFile(p, pem.EncodeToMemory(b), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return cert, key
}

func TestCertReload(t *testing.T) {
	dir := t.TempDir()
	r := &certReloader{}
	r.cert, r.key = writeCert(t, dir, 1)
	first, err := r.get(nil)
	if err != nil {
		t.Fatal(err)
	}
	writeCert(t, dir, 2)
	if c, _ := r.get(nil); c != first {
		t.Error("read again before certCheckEvery")
	}
	r.checked = time.Now().Add(-certCheckEvery)
	second, err := r.get(nil)
	if err != nil || bytes.Equal(second.Certificate[0], first.Certificate[0]) {
		t.Errorf("the renewed certificate is not used (%v)", err)
	}
	// A damaged renewal keeps the last good one.
	if err := os.WriteFile(r.key, []byte("half"), 0o600); err != nil {
		t.Fatal(err)
	}
	r.checked = time.Now().Add(-certCheckEvery)
	if c, err := r.get(nil); err != nil || c != second {
		t.Errorf("damaged renewal: %v", err)
	}
	if _, err := (&certReloader{cert: r.cert, key: r.key}).get(nil); err == nil {
		t.Error("a damaged pair is accepted at startup")
	}
}

func TestLimitListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := &limitListener{Listener: ln, slots: make(chan struct{}, 1), done: make(chan struct{})}
	accepted := make(chan net.Conn)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				close(accepted)
				return
			}
			accepted <- c
		}
	}()
	for range 2 {
		c, err := new(net.Dialer).DialContext(context.Background(), "tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
	}
	first := <-accepted
	select {
	case <-accepted:
		t.Fatal("a second connection was accepted over the limit")
	case <-time.After(100 * time.Millisecond):
	}
	_ = first.Close()
	_ = first.Close() // releases once
	<-accepted
	if len(l.slots) != 1 {
		t.Errorf("%d slots taken", len(l.slots))
	}
	_ = l.Close() // with every slot taken, Accept still ends
	if _, ok := <-accepted; ok {
		t.Error("accepted after Close")
	}
}
