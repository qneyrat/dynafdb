package catalog

import (
	"bufio"
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
)

// Keyring holds the master keys that encrypt the secrets of the access
// keys in FoundationDB. SigV4 needs the secret itself, so it cannot be
// hashed: without a keyring it would sit in clear in the cluster and in
// each of its backups. The first key encrypts, all of them decrypt
// (rotation: add a new first key everywhere, run dynafdbctl keys rewrap,
// then remove the old one).
type Keyring struct {
	order []string
	aeads map[string]cipher.AEAD
}

var masterKeyID = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// ParseKeyring reads one key per line, "<id> <base64 of 32 bytes>"; blank
// lines and lines starting with '#' are skipped.
func ParseKeyring(b []byte) (*Keyring, error) {
	k := &Keyring{aeads: map[string]cipher.AEAD{}}
	sc := bufio.NewScanner(bytes.NewReader(b))
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		// Errors never quote the line: it holds a key.
		f := strings.Fields(line)
		if len(f) != 2 || !masterKeyID.MatchString(f[0]) {
			return nil, fmt.Errorf("master keys, line %d: want \"<id> <base64 key>\"", n)
		}
		raw, err := base64.StdEncoding.DecodeString(f[1])
		if err != nil || len(raw) != 32 {
			return nil, fmt.Errorf("master keys, line %d: the key must be 32 bytes in base64", n)
		}
		if k.aeads[f[0]] != nil {
			return nil, fmt.Errorf("master keys, line %d: id %q repeated", n, f[0])
		}
		block, err := aes.NewCipher(raw)
		if err != nil {
			return nil, err
		}
		if k.aeads[f[0]], err = cipher.NewGCM(block); err != nil {
			return nil, err
		}
		k.order = append(k.order, f[0])
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(k.order) == 0 {
		return nil, errors.New("master keys: no key")
	}
	return k, nil
}

// EnvMasterKeys holds the content of a master key file when no file is
// given.
const EnvMasterKeys = "DYNAFDB_MASTER_KEYS"

// LoadKeyring reads the keyring from file, else from $DYNAFDB_MASTER_KEYS;
// nil when neither is set.
func LoadKeyring(file string) (*Keyring, error) {
	if file != "" {
		b, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		return ParseKeyring(b)
	}
	if v := os.Getenv(EnvMasterKeys); v != "" {
		return ParseKeyring([]byte(v))
	}
	return nil, nil
}

// SealedSecret is a secret encrypted with AES-256-GCM. The access key ID
// is authenticated with it: a sealed secret copied to another access key
// does not open.
type SealedSecret struct {
	KeyID string `json:"kid"`
	Nonce []byte `json:"nonce"`
	Data  []byte `json:"data"`
}

func secretAAD(ak string) []byte { return []byte("dynafdb-cred-v1\x00" + ak) }

func (k *Keyring) seal(ak, secret string) (*SealedSecret, error) {
	id := k.order[0]
	a := k.aeads[id]
	nonce := make([]byte, a.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	return &SealedSecret{KeyID: id, Nonce: nonce, Data: a.Seal(nil, nonce, []byte(secret), secretAAD(ak))}, nil
}

func (k *Keyring) open(ak string, s *SealedSecret) (string, error) {
	if k == nil {
		return "", fmt.Errorf("catalog: the secret of %s is encrypted and no master key is configured", ak)
	}
	a := k.aeads[s.KeyID]
	if a == nil {
		return "", fmt.Errorf("catalog: the secret of %s is encrypted with master key %q, which is not configured", ak, s.KeyID)
	}
	if len(s.Nonce) != a.NonceSize() {
		return "", fmt.Errorf("catalog: the secret of %s is damaged", ak)
	}
	b, err := a.Open(nil, s.Nonce, s.Data, secretAAD(ak))
	if err != nil {
		return "", fmt.Errorf("catalog: the secret of %s does not open with master key %q", ak, s.KeyID)
	}
	return string(b), nil
}
