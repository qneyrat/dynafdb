package catalog_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/authz"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/sigv4"
)

func masterKey(id string, b byte) string {
	return id + " " + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{b}, 32)) + "\n"
}

func keyring(t *testing.T, s string) *catalog.Keyring {
	t.Helper()
	k, err := catalog.ParseKeyring([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// stored reads everything the cell's catalog holds.
func stored(t *testing.T, db *fdbx.DB) []byte {
	t.Helper()
	dir, err := db.Dir(context.Background(), "catalog")
	if err != nil {
		t.Fatal(err)
	}
	b, err := fdbx.Read(context.Background(), db, func(tr fdb.ReadTransaction) ([]byte, error) {
		kvs, err := tr.GetRange(dir, fdb.RangeOptions{}).GetSliceWithError()
		var out []byte
		for _, kv := range kvs {
			out = append(append(out, kv.Key...), kv.Value...)
		}
		return out, err
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestCredentialSecrets(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	open := func(keys string) *catalog.Catalog {
		cfg := catalog.Config{Region: "us-east-1", Account: "000000000000"}
		if keys != "" {
			cfg.Keyring = keyring(t, keys)
		}
		c, err := catalog.New(ctx, db, cfg)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	k1, k2 := masterKey("k1", 1), masterKey("k2", 2)

	plain, err := open("").CreateCredential(ctx, "plain")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(stored(t, db), []byte(plain.Secret)) {
		t.Fatal("the witness is not stored in clear: the check below proves nothing")
	}
	if n, err := open(k1).RewrapCredentials(ctx); err != nil || n != 1 {
		t.Fatalf("rewrap: %d, %v", n, err)
	}
	cr, err := open(k1).CreateCredential(ctx, "sealed")
	if err != nil {
		t.Fatal(err)
	}
	b := stored(t, db)
	for _, c := range []*catalog.Credential{plain, cr} {
		if bytes.Contains(b, []byte(c.Secret)) {
			t.Errorf("the secret of %s is stored in clear", c.Name)
		}
		if s, _, err := open(k1).Credentials().Lookup(ctx, c.AccessKeyID); err != nil || s != c.Secret {
			t.Errorf("%s: lookup %v", c.Name, err)
		}
	}
	// Changing a key needs no master key and keeps the secret sealed.
	if err := open("").SetCredentialDisabled(ctx, cr.AccessKeyID, true); err != nil {
		t.Fatal(err)
	}
	if _, _, err := open(k1).Credentials().Lookup(ctx, cr.AccessKeyID); !errors.Is(err, sigv4.ErrUnknownAccessKey) {
		t.Errorf("disabled key: %v", err)
	}
	if err := open("").SetCredentialDisabled(ctx, cr.AccessKeyID, false); err != nil {
		t.Fatal(err)
	}
	// Rotation: both keys, rewrap, the new one alone.
	if n, err := open(k2 + k1).RewrapCredentials(ctx); err != nil || n != 2 {
		t.Fatalf("rotation: %d, %v", n, err)
	}
	if s, _, err := open(k2).Credentials().Lookup(ctx, cr.AccessKeyID); err != nil || s != cr.Secret {
		t.Errorf("after rotation: %v", err)
	}
	// Without the right master key the access key does not work.
	for _, keys := range []string{"", k1, masterKey("k2", 9)} {
		if s, _, err := open(keys).Credentials().Lookup(ctx, cr.AccessKeyID); err == nil {
			t.Errorf("opened without the master key: %q", s)
		}
	}
	// A listing never carries a secret.
	list, err := open(k2).ListCredentials(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range list {
		if c.Secret != "" {
			t.Errorf("%s: a listing carries the secret", c.Name)
		}
	}
	// A sealed secret copied to another access key (by someone who can write
	// in FDB, to use it under other rights) does not open.
	moved := *list[0]
	moved.AccessKeyID = "MOVED"
	if moved.Sealed == nil {
		t.Fatal("the listed key is not sealed: nothing to move")
	}
	if err := open("").PutCredential(ctx, &moved); err != nil {
		t.Fatal(err)
	}
	if s, _, err := open(k2).Credentials().Lookup(ctx, "MOVED"); err == nil {
		t.Errorf("a sealed secret opens under another access key: %q", s)
	}
}

func TestKeyringErrorsHideTheKey(t *testing.T) {
	secret := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	for _, s := range []string{"", "# only a comment", secret, "id " + secret[:20], "id " + secret + " x", "a " + secret + "\na " + secret, "bad/id " + secret} {
		_, err := catalog.ParseKeyring([]byte(s))
		if err == nil {
			t.Errorf("%q accepted", s)
		} else if strings.Contains(err.Error(), secret[:20]) {
			t.Errorf("the error shows the key: %v", err)
		}
	}
}

func TestCredentialRights(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	c, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	rights := func(ak string) authz.Rights {
		_, p, err := c.Credentials().Lookup(ctx, ak)
		if err != nil {
			t.Fatal(err)
		}
		return p.Data.(authz.Holder).AccessRights()
	}
	read := authz.Rights{Allow: []authz.Rule{{Actions: []string{"@read"}, Tables: []string{"a"}}}}
	cr, err := c.CreateCredentialWithRights(ctx, "reader", read)
	if err != nil {
		t.Fatal(err)
	}
	if r := rights(cr.AccessKeyID); !r.Allows("GetItem", "a") || r.Allows("PutItem", "a") {
		t.Errorf("rights: %v", r)
	}
	if err := c.SetCredentialRights(ctx, cr.AccessKeyID, authz.Admin()); err != nil {
		t.Fatal(err)
	}
	if !rights(cr.AccessKeyID).Full() {
		t.Error("rights not replaced")
	}
	// A key stored without rights may do nothing.
	if err := c.PutCredential(ctx, &catalog.Credential{AccessKeyID: "OLD", Secret: "s", Name: "old"}); err != nil {
		t.Fatal(err)
	}
	if rights("OLD").Allows("GetItem", "a") {
		t.Error("a key without rights is allowed")
	}
	if _, err := c.CreateCredentialWithRights(ctx, "bad", authz.Rights{Allow: []authz.Rule{{Actions: []string{"Nope"}, Tables: []string{"a"}}}}); err == nil {
		t.Error("invalid rights stored")
	}
}

// TestUnknownKeysDoNotLoadFDB sends many unknown access keys at once: they
// share the reads, at most one per MissEvery.
func TestUnknownKeysDoNotLoadFDB(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	c, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	st := c.Credentials()
	st.MissEvery = time.Hour
	if _, _, err := st.Lookup(ctx, "FIRST"); !errors.Is(err, sigv4.ErrUnknownAccessKey) {
		t.Fatal(err)
	}
	cr, err := c.CreateCredential(ctx, "later")
	if err != nil {
		t.Fatal(err)
	}
	// Within MissEvery nothing is read: the new key is not seen.
	for _, ak := range []string{"A", "B", cr.AccessKeyID, strings.Repeat("x", 5000), "a\x00b", ""} {
		if _, _, err := st.Lookup(ctx, ak); !errors.Is(err, sigv4.ErrUnknownAccessKey) {
			t.Errorf("%.10q: %v", ak, err)
		}
	}
	st.MissEvery = time.Nanosecond
	if _, _, err := st.Lookup(ctx, cr.AccessKeyID); err != nil {
		t.Errorf("new key after MissEvery: %v", err)
	}
}
