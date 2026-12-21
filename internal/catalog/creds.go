package catalog

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/sigv4"
)

// Credential is an access key stored in the catalog, ('cred', accessKeyID).
type Credential struct {
	AccessKeyID string    `json:"accessKeyId"`
	Secret      string    `json:"secret"`
	Name        string    `json:"name"`
	Account     string    `json:"account,omitempty"`
	Disabled    bool      `json:"disabled,omitempty"`
	CreatedAt   time.Time `json:"createdAt"`
	// Rights is reserved for per-table and per-action permissions (plan
	// §4.12); empty means every right.
	Rights json.RawMessage `json:"rights,omitempty"`
}

func (c *Catalog) credKey(ak string) fdb.Key { return c.meta.Pack(tuple.Tuple{"cred", ak}) }

const keyAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"

func randomString(n int, alphabet string) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	for i := range b {
		b[i] = alphabet[int(b[i])%len(alphabet)]
	}
	return string(b)
}

// CreateCredential stores a new access key for name and returns it with its
// secret (shown once).
func (c *Catalog) CreateCredential(ctx context.Context, name string) (*Credential, error) {
	cr := &Credential{
		AccessKeyID: "DYNA" + randomString(16, keyAlphabet),
		Secret:      randomString(40, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"),
		Name:        name,
		Account:     c.cfg.Account,
		CreatedAt:   c.cfg.Now().UTC(),
	}
	return cr, c.PutCredential(ctx, cr)
}

// PutCredential stores or replaces a credential.
func (c *Catalog) PutCredential(ctx context.Context, cr *Credential) error {
	b, err := json.Marshal(cr)
	if err != nil {
		return err
	}
	_, err = fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (struct{}, error) {
		tr.Set(c.credKey(cr.AccessKeyID), b)
		return struct{}{}, nil
	})
	return err
}

// SetCredentialDisabled enables or disables an access key.
func (c *Catalog) SetCredentialDisabled(ctx context.Context, ak string, disabled bool) error {
	_, err := fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (struct{}, error) {
		cr, err := c.credential(tr, ak)
		if err != nil {
			return struct{}{}, err
		}
		if cr == nil {
			return struct{}{}, fmt.Errorf("catalog: no access key %q", ak)
		}
		cr.Disabled = disabled
		b, _ := json.Marshal(cr)
		tr.Set(c.credKey(ak), b)
		return struct{}{}, nil
	})
	return err
}

// DeleteCredential removes an access key.
func (c *Catalog) DeleteCredential(ctx context.Context, ak string) error {
	_, err := fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (struct{}, error) {
		tr.Clear(c.credKey(ak))
		return struct{}{}, nil
	})
	return err
}

// ListCredentials returns every access key (secrets included).
func (c *Catalog) ListCredentials(ctx context.Context) ([]*Credential, error) {
	return fdbx.Read(ctx, c.db, func(tr fdb.ReadTransaction) ([]*Credential, error) {
		b, e := c.meta.Sub("cred").FDBRangeKeys()
		kvs, err := fdbx.ReadAll(tr, b.FDBKey(), e.FDBKey())
		if err != nil {
			return nil, err
		}
		out := make([]*Credential, 0, len(kvs))
		for _, kv := range kvs {
			var cr Credential
			if err := json.Unmarshal(kv.Value, &cr); err != nil {
				return nil, err
			}
			out = append(out, &cr)
		}
		return out, nil
	})
}

func (c *Catalog) credential(tr fdb.ReadTransaction, ak string) (*Credential, error) {
	v, err := tr.Get(c.credKey(ak)).Get()
	if err != nil || v == nil {
		return nil, err
	}
	var cr Credential
	if err := json.Unmarshal(v, &cr); err != nil {
		return nil, err
	}
	return &cr, nil
}

// CredentialStore is a sigv4.CredentialStore backed by the catalog, with a
// small cache: a disabled or deleted key keeps working for at most TTL on
// a pod that had it cached.
type CredentialStore struct {
	Catalog *Catalog
	TTL     time.Duration // default 10 s

	mu    sync.Mutex
	cache map[string]credEntry
}

type credEntry struct {
	cr      *Credential
	expires time.Time
}

// Credentials returns the catalog's credential store.
func (c *Catalog) Credentials() *CredentialStore { return &CredentialStore{Catalog: c} }

// Lookup implements sigv4.CredentialStore.
func (s *CredentialStore) Lookup(ctx context.Context, ak string) (string, sigv4.Principal, error) {
	ttl := s.TTL
	if ttl == 0 {
		ttl = 10 * time.Second
	}
	now := time.Now()
	s.mu.Lock()
	e, ok := s.cache[ak]
	s.mu.Unlock()
	if !ok || now.After(e.expires) {
		if strings.ContainsAny(ak, "\x00") {
			return "", sigv4.Principal{}, sigv4.ErrUnknownAccessKey
		}
		cr, err := fdbx.Read(ctx, s.Catalog.db, func(tr fdb.ReadTransaction) (*Credential, error) {
			return s.Catalog.credential(tr.Snapshot(), ak)
		})
		if err != nil {
			return "", sigv4.Principal{}, err
		}
		e = credEntry{cr: cr, expires: now.Add(ttl)}
		s.mu.Lock()
		if s.cache == nil {
			s.cache = map[string]credEntry{}
		}
		if len(s.cache) > 10000 {
			clear(s.cache)
		}
		s.cache[ak] = e
		s.mu.Unlock()
	}
	if e.cr == nil || e.cr.Disabled {
		return "", sigv4.Principal{}, sigv4.ErrUnknownAccessKey
	}
	acct := e.cr.Account
	if acct == "" {
		acct = s.Catalog.cfg.Account
	}
	return e.cr.Secret, sigv4.Principal{AccessKeyID: ak, Name: e.cr.Name, AccountID: acct, Data: e.cr}, nil
}
