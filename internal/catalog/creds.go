package catalog

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"regexp"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/authz"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/sigv4"
)

// Credential is an access key stored in the catalog, ('cred', accessKeyID).
type Credential struct {
	AccessKeyID string `json:"accessKeyId"`
	// Secret is the secret in clear: always set in memory, stored only
	// when the catalog has no Keyring (Sealed is stored otherwise).
	Secret    string        `json:"secret,omitempty"`
	Sealed    *SealedSecret `json:"sealed,omitempty"`
	Name      string        `json:"name"`
	Account   string        `json:"account,omitempty"`
	Disabled  bool          `json:"disabled,omitempty"`
	CreatedAt time.Time     `json:"createdAt"`
	// Rights are the authz.Rights of the key; absent or unreadable, the
	// key may do nothing.
	Rights json.RawMessage `json:"rights,omitempty"`

	rights authz.Rights // Rights, parsed when the key is loaded
}

// AccessRights implements authz.Holder.
func (c *Credential) AccessRights() authz.Rights { return c.rights }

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

// CreateCredential stores a new access key that may do everything and
// returns it with its secret (shown once).
func (c *Catalog) CreateCredential(ctx context.Context, name string) (*Credential, error) {
	return c.CreateCredentialWithRights(ctx, name, authz.Admin())
}

// CreateCredentialWithRights stores a new access key limited to rights and
// returns it with its secret (shown once).
func (c *Catalog) CreateCredentialWithRights(ctx context.Context, name string, rights authz.Rights) (*Credential, error) {
	raw, err := marshalRights(rights)
	if err != nil {
		return nil, err
	}
	cr := &Credential{
		AccessKeyID: "DYNA" + randomString(16, keyAlphabet),
		Secret:      randomString(40, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"),
		Name:        name,
		Account:     c.cfg.Account,
		CreatedAt:   c.cfg.Now().UTC(),
		Rights:      raw,
		rights:      rights,
	}
	return cr, c.PutCredential(ctx, cr)
}

func marshalRights(r authz.Rights) (json.RawMessage, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(r)
}

// encodeCredential returns the stored form of cr, its secret sealed when
// the catalog has a keyring.
func (c *Catalog) encodeCredential(cr *Credential) ([]byte, error) {
	st := *cr
	if c.cfg.Keyring != nil {
		s, err := c.cfg.Keyring.seal(cr.AccessKeyID, cr.Secret)
		if err != nil {
			return nil, err
		}
		st.Secret, st.Sealed = "", s
	}
	return json.Marshal(&st)
}

// PutCredential stores or replaces a credential.
func (c *Catalog) PutCredential(ctx context.Context, cr *Credential) error {
	b, err := c.encodeCredential(cr)
	if err != nil {
		return err
	}
	_, err = fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (struct{}, error) {
		tr.Set(c.credKey(cr.AccessKeyID), b)
		return struct{}{}, nil
	})
	return err
}

// updateCredential changes a stored credential without opening its secret
// (no master key needed).
func (c *Catalog) updateCredential(ctx context.Context, ak string, fn func(*Credential) error) error {
	_, err := fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (struct{}, error) {
		cr, err := c.credential(tr, ak)
		if err != nil {
			return struct{}{}, err
		}
		if cr == nil {
			return struct{}{}, fmt.Errorf("catalog: no access key %q", ak)
		}
		if err := fn(cr); err != nil {
			return struct{}{}, err
		}
		b, err := json.Marshal(cr)
		if err != nil {
			return struct{}{}, err
		}
		tr.Set(c.credKey(ak), b)
		return struct{}{}, nil
	})
	return err
}

// SetCredentialDisabled enables or disables an access key.
func (c *Catalog) SetCredentialDisabled(ctx context.Context, ak string, disabled bool) error {
	return c.updateCredential(ctx, ak, func(cr *Credential) error { cr.Disabled = disabled; return nil })
}

// SetCredentialRights replaces the rights of an access key.
func (c *Catalog) SetCredentialRights(ctx context.Context, ak string, rights authz.Rights) error {
	raw, err := marshalRights(rights)
	if err != nil {
		return err
	}
	return c.updateCredential(ctx, ak, func(cr *Credential) error { cr.Rights = raw; return nil })
}

// RewrapCredentials encrypts every secret with the keyring's first key:
// those in clear and those sealed with an older key. It returns how many
// it changed.
func (c *Catalog) RewrapCredentials(ctx context.Context) (int, error) {
	k := c.cfg.Keyring
	if k == nil {
		return 0, fmt.Errorf("catalog: no master key configured")
	}
	list, err := c.ListCredentials(ctx)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, cr := range list {
		if cr.Sealed != nil && cr.Sealed.KeyID == k.order[0] {
			continue
		}
		err := c.updateCredential(ctx, cr.AccessKeyID, func(cur *Credential) error {
			if err := c.openSecret(cur); err != nil {
				return err
			}
			s, err := k.seal(cur.AccessKeyID, cur.Secret)
			if err != nil {
				return err
			}
			cur.Secret, cur.Sealed = "", s
			return nil
		})
		if err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// openSecret sets cr.Secret from cr.Sealed.
func (c *Catalog) openSecret(cr *Credential) error {
	if cr.Sealed == nil {
		return nil
	}
	s, err := c.cfg.Keyring.open(cr.AccessKeyID, cr.Sealed)
	if err != nil {
		return err
	}
	cr.Secret = s
	return nil
}

// DeleteCredential removes an access key.
func (c *Catalog) DeleteCredential(ctx context.Context, ak string) error {
	_, err := fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (struct{}, error) {
		tr.Clear(c.credKey(ak))
		return struct{}{}, nil
	})
	return err
}

// ListCredentials returns every access key as stored: the secrets are not
// opened (Secret is empty when Sealed is set).
func (c *Catalog) ListCredentials(ctx context.Context) ([]*Credential, error) {
	return fdbx.Read(ctx, c.db, func(tr fdb.ReadTransaction) ([]*Credential, error) {
		return c.credentials(tr)
	})
}

func (c *Catalog) credentials(tr fdb.ReadTransaction) ([]*Credential, error) {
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

// CredentialStore is a sigv4.CredentialStore backed by the catalog. It
// keeps every access key in memory and reads them again at most TTL later:
// a key disabled, deleted or restricted keeps working for at most TTL on
// each pod. An access key it does not know causes a read too (a key just
// created works at once), but no more than one per MissEvery whatever the
// requests: unauthenticated callers cannot load FoundationDB.
type CredentialStore struct {
	Catalog   *Catalog
	TTL       time.Duration // default 10 s
	MissEvery time.Duration // default 1 s

	mu      sync.Mutex
	loaded  time.Time
	keys    map[string]*Credential
	reading *credRead // the read in progress, shared by the requests that need it
}

type credRead struct {
	done chan struct{}
	keys map[string]*Credential
	err  error
}

// credReadTimeout bounds the shared read, which no request's context
// cancels.
const credReadTimeout = 5 * time.Second

// Credentials returns the catalog's credential store.
func (c *Catalog) Credentials() *CredentialStore { return &CredentialStore{Catalog: c} }

var accessKeyPattern = regexp.MustCompile(`^[A-Za-z0-9_]{1,128}$`)

// Lookup implements sigv4.CredentialStore.
func (s *CredentialStore) Lookup(ctx context.Context, ak string) (string, sigv4.Principal, error) {
	if !accessKeyPattern.MatchString(ak) {
		return "", sigv4.Principal{}, sigv4.ErrUnknownAccessKey
	}
	cr, err := s.get(ctx, ak)
	if err != nil {
		return "", sigv4.Principal{}, err
	}
	if cr == nil || cr.Disabled {
		return "", sigv4.Principal{}, sigv4.ErrUnknownAccessKey
	}
	acct := cr.Account
	if acct == "" {
		acct = s.Catalog.cfg.Account
	}
	return cr.Secret, sigv4.Principal{AccessKeyID: ak, Name: cr.Name, AccountID: acct, Data: cr}, nil
}

func (s *CredentialStore) get(ctx context.Context, ak string) (*Credential, error) {
	ttl, miss := s.TTL, s.MissEvery
	if ttl == 0 {
		ttl = 10 * time.Second
	}
	if miss == 0 {
		miss = time.Second
	}
	s.mu.Lock()
	age := time.Since(s.loaded)
	cr := s.keys[ak]
	if s.keys != nil && age < ttl && (cr != nil || age < miss) {
		s.mu.Unlock()
		return cr, nil
	}
	r := s.reading
	if r == nil {
		r = &credRead{done: make(chan struct{})}
		s.reading = r
		go s.read(context.WithoutCancel(ctx), r)
	}
	s.mu.Unlock()
	select {
	case <-r.done:
		return r.keys[ak], r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *CredentialStore) read(ctx context.Context, r *credRead) {
	ctx, cancel := context.WithTimeout(ctx, credReadTimeout)
	defer cancel()
	start := time.Now()
	r.keys, r.err = s.load(ctx)
	s.mu.Lock()
	if r.err == nil {
		s.keys, s.loaded = r.keys, start
	}
	s.reading = nil
	s.mu.Unlock()
	close(r.done)
}

func (s *CredentialStore) load(ctx context.Context) (map[string]*Credential, error) {
	list, err := fdbx.Read(ctx, s.Catalog.db, func(tr fdb.ReadTransaction) ([]*Credential, error) {
		return s.Catalog.credentials(tr.Snapshot())
	})
	if err != nil {
		return nil, err
	}
	keys := make(map[string]*Credential, len(list))
	for _, c := range list {
		// One bad entry must not lock the other keys out.
		if err := s.Catalog.openSecret(c); err != nil {
			s.Catalog.warn("access key unusable", "access_key", c.AccessKeyID, "err", err)
			continue
		}
		if c.rights, err = authz.ParseRights(c.Rights); err != nil {
			s.Catalog.warn("access key without readable rights: it may do nothing", "access_key", c.AccessKeyID, "err", err)
		}
		keys[c.AccessKeyID] = c
	}
	return keys, nil
}
