// Package sigv4: Authorization header parsing and request verification.
package sigv4

import (
	"context"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"
)

// DefaultMaxSkew is the clock tolerance DynamoDB applies to X-Amz-Date.
const DefaultMaxSkew = 15 * time.Minute

// DefaultService is the signing name of both DynamoDB and DynamoDB Streams.
const DefaultService = "dynamodb"

// Principal is the identity behind an access key. The store fills it; the
// verifier only sets AccessKeyID when the store left it empty.
type Principal struct {
	AccessKeyID string
	// Name is a human readable identity (user or role name).
	Name string
	// AccountID is the 12-digit account the key belongs to, used in ARNs.
	AccountID string
	// Data is opaque to this package: rights per table and action, etc.
	Data any
}

// CredentialStore maps an access key ID to its secret key and Principal.
// It returns ErrUnknownAccessKey (possibly wrapped) when the key does not
// exist or is disabled; any other error is treated as an internal failure.
type CredentialStore interface {
	Lookup(ctx context.Context, accessKeyID string) (secret string, principal Principal, err error)
}

// Credential is one entry of a StaticStore.
type Credential struct {
	Secret    string
	Principal Principal
}

// StaticStore is an in-memory CredentialStore keyed by access key ID.
type StaticStore map[string]Credential

// Lookup implements CredentialStore.
func (s StaticStore) Lookup(_ context.Context, accessKeyID string) (string, Principal, error) {
	c, ok := s[accessKeyID]
	if !ok {
		return "", Principal{}, ErrUnknownAccessKey
	}
	return c.Secret, c.Principal, nil
}

// Authorization is a parsed SigV4 Authorization header.
type Authorization struct {
	Algorithm     string
	Credential    string // AKID/date/region/service/terminator
	SignedHeaders []string
	Signature     string
}

// ParseAuthorization parses the Authorization header the way DynamoDB does.
// hasDate tells whether the request carries an X-Amz-Date or Date header:
// its absence is reported together with missing parameters.
//
// The header is trimmed. Its first token (up to a space, tab or comma) is
// the algorithm. A header starting with "AWS4-" is parsed; one starting with
// "aws4-" in another case is an IncompleteSignatureException ("Algorithm
// must start with 'AWS4-'"); "Bearer" followed by parameters is parsed too
// (Verify then answers MissingAuthenticationTokenException "Missing
// Authentication Token"); anything else is a missing token. Parameters are
// separated by any run of spaces, tabs and commas, so "Credential = x" lacks
// an equal sign and "SignedHeaders=host; x-amz-date" too. An empty
// Credential or Signature counts as missing; an empty SignedHeaders does
// not. The algorithm itself is checked by Verify, later.
func ParseAuthorization(header string, hasDate bool) (*Authorization, error) {
	h := strings.Trim(header, " \t")
	alg, rest := h, ""
	if i := strings.IndexAny(h, " \t,"); i >= 0 {
		alg, rest = h[:i], h[i:]
	}
	switch {
	case strings.HasPrefix(h, "AWS4-"):
	case len(h) >= 5 && strings.EqualFold(h[:5], "AWS4-"):
		return nil, newErr(CodeIncompleteSignature, "Algorithm must start with 'AWS4-'; got '"+h+"'")
	case strings.EqualFold(alg, bearer) && rest != "":
	default:
		return nil, newErr(CodeMissingAuthenticationToken, MsgMissingAuthenticationToken)
	}
	var cred, signed, sig string
	var haveSigned bool
	for _, part := range strings.FieldsFunc(rest, func(r rune) bool { return r == ' ' || r == '\t' || r == ',' }) {
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			return nil, errMissingEqual(h)
		}
		switch k {
		case "Credential":
			cred = v
		case "SignedHeaders":
			signed, haveSigned = v, true
		case "Signature":
			sig = v
		}
	}
	var problems []string
	if cred == "" {
		problems = append(problems, "Authorization header requires 'Credential' parameter.")
	}
	if sig == "" {
		problems = append(problems, "Authorization header requires 'Signature' parameter.")
	}
	if !haveSigned {
		problems = append(problems, "Authorization header requires 'SignedHeaders' parameter.")
	}
	if !hasDate {
		problems = append(problems, "Authorization header requires existence of either a 'X-Amz-Date' or a 'Date' header.")
	}
	if len(problems) > 0 {
		return nil, errIncomplete(problems, h)
	}
	a := &Authorization{Algorithm: alg, Credential: cred, Signature: sig}
	for _, sh := range strings.Split(signed, ";") {
		if sh = strings.ToLower(strings.TrimSpace(sh)); sh != "" {
			a.SignedHeaders = append(a.SignedHeaders, sh)
		}
	}
	return a, nil
}

// bearer is the other scheme DynamoDB parses like SigV4 before refusing it.
const bearer = "Bearer"

// splitScope splits a credential on '/' like Java's String.split: trailing
// empty elements are dropped ("AK/date/region/service/" has 4 elements).
func splitScope(cred string) []string {
	parts := strings.Split(cred, "/")
	for len(parts) > 0 && parts[len(parts)-1] == "" {
		parts = parts[:len(parts)-1]
	}
	return parts
}

// Verifier checks SigV4 signatures. The zero value is not usable: Store is
// required. Other fields have defaults. A Verifier is safe for concurrent use
// and must not be copied after first use.
type Verifier struct {
	Store CredentialStore
	// Service is the expected signing name; default "dynamodb".
	Service string
	// Region is the expected region; empty accepts any region.
	Region string
	// MaxSkew is the clock tolerance; default 15 minutes.
	MaxSkew time.Duration
	// Now returns the current time; default time.Now.
	Now func() time.Time

	mu   sync.Mutex
	keys map[keyCacheKey][]byte
}

type keyCacheKey struct{ secret, date, region, service string }

const keyCacheMax = 4096

// Verify checks the signature of r, whose body has already been read into
// body. It returns the Principal of the access key, or an *Error to send to
// the client, or another error coming from the CredentialStore.
func (v *Verifier) Verify(ctx context.Context, r *http.Request, body []byte) (Principal, error) {
	h, err := v.verifyHeaders(ctx, r)
	if err != nil {
		return Principal{}, err
	}
	canonical := CanonicalRequest(r, h.signed, hexSHA256(body))
	toSign := StringToSign(h.dateStr, h.date+"/"+h.region+"/"+h.service+"/"+Terminator, canonical)
	key := v.signingKey(h.secret, h.date, h.region, h.service)
	want := hex.EncodeToString(hmacSHA256(key, toSign))
	if subtle.ConstantTimeCompare([]byte(want), []byte(strings.ToLower(h.signature))) != 1 {
		return Principal{}, newErr(CodeInvalidSignature, MsgSignatureMismatch)
	}
	return h.principal, nil
}

// VerifyHeaders makes every check of Verify that needs no body: all but
// the signature itself. A nil error does not authenticate the request; an
// error is the one Verify would return.
func (v *Verifier) VerifyHeaders(ctx context.Context, r *http.Request) error {
	_, err := v.verifyHeaders(ctx, r)
	return err
}

// signedHeaders is what verifyHeaders leaves to check.
type signedHeaders struct {
	dateStr, date, region, service string
	signed                         []string
	signature, secret              string
	principal                      Principal
}

func (v *Verifier) verifyHeaders(ctx context.Context, r *http.Request) (*signedHeaders, error) {
	header := r.Header.Get("Authorization")
	// X-Amz-Date wins over Date even when empty: an empty X-Amz-Date is
	// reported as a missing date although Date is set.
	var dateStr string
	if vals := r.Header.Values("X-Amz-Date"); len(vals) > 0 {
		dateStr = strings.Trim(vals[0], " \t")
	} else {
		dateStr = strings.Trim(r.Header.Get("Date"), " \t")
	}
	auth, err := ParseAuthorization(header, dateStr != "")
	if err != nil {
		return nil, err
	}
	reqTime, ok := ParseDate(dateStr)
	if !ok {
		return nil, errBadDate(dateStr)
	}

	now := v.now().UTC().Truncate(time.Second)
	skew := v.MaxSkew
	if skew <= 0 {
		skew = DefaultMaxSkew
	}
	if reqTime.Before(now.Add(-skew)) {
		return nil, errExpired(reqTime, now, skew)
	}
	if reqTime.After(now.Add(skew)) {
		return nil, errNotYetCurrent(reqTime, now, skew)
	}
	if !contains(auth.SignedHeaders, "host") && !contains(auth.SignedHeaders, ":authority") {
		return nil, newErr(CodeInvalidSignature, MsgHostNotSigned)
	}
	if strings.EqualFold(auth.Algorithm, bearer) {
		return nil, newErr(CodeMissingAuthenticationToken, MsgMissingAuthenticationTokenShort)
	}
	if !strings.EqualFold(auth.Algorithm, Algorithm) {
		return nil, errUnsupportedAlgorithm(auth.Algorithm)
	}
	scope := splitScope(auth.Credential)
	if len(scope) != 5 {
		return nil, errCredentialParts(auth.Credential)
	}
	akid, sDate, sRegion, sService, sTerm := scope[0], scope[1], scope[2], scope[3], scope[4]

	service := v.service()
	var bad strings.Builder
	if sRegion == "" || (v.Region != "" && sRegion != v.Region) {
		bad.WriteString("Credential should be scoped to a valid region. ")
	}
	if sService != service {
		bad.WriteString("Credential should be scoped to correct service: '" + service + "'. ")
	}
	if sTerm != Terminator {
		bad.WriteString("Credential should be scoped with a valid terminator: '" + Terminator + "'. ")
	}
	if sDate != reqTime.Format("20060102") {
		bad.WriteString("Date in Credential scope does not match YYYYMMDD from ISO-8601 version of date from HTTP. ")
	}
	if bad.Len() > 0 {
		return nil, newErr(CodeInvalidSignature, bad.String())
	}

	if akid == "" {
		return nil, newErr(CodeUnrecognizedClient, MsgUnrecognizedClient)
	}
	secret, principal, err := v.Store.Lookup(ctx, akid)
	if err != nil {
		if errors.Is(err, ErrUnknownAccessKey) {
			return nil, newErr(CodeUnrecognizedClient, MsgUnrecognizedClient)
		}
		return nil, err
	}
	if principal.AccessKeyID == "" {
		principal.AccessKeyID = akid
	}
	// X-Amz-Target selects the operation: left out of the signature, it
	// could be swapped (GetItem to DeleteItem) on a captured request. The
	// real service does not refuse it before the key lookup (golden files);
	// what it does after is not observable without real credentials.
	if len(r.Header.Values("X-Amz-Target")) > 0 && !contains(auth.SignedHeaders, "x-amz-target") {
		return nil, newErr(CodeInvalidSignature, MsgTargetNotSigned)
	}
	return &signedHeaders{dateStr: dateStr, date: sDate, region: sRegion, service: sService,
		signed: auth.SignedHeaders, signature: auth.Signature, secret: secret, principal: principal}, nil
}

func (v *Verifier) now() time.Time {
	if v.Now != nil {
		return v.Now()
	}
	return time.Now()
}

func (v *Verifier) service() string {
	if v.Service != "" {
		return v.Service
	}
	return DefaultService
}

func (v *Verifier) signingKey(secret, date, region, service string) []byte {
	ck := keyCacheKey{secret, date, region, service}
	v.mu.Lock()
	k, ok := v.keys[ck]
	v.mu.Unlock()
	if ok {
		return k
	}
	k = SigningKey(secret, date, region, service)
	v.mu.Lock()
	if v.keys == nil || len(v.keys) >= keyCacheMax {
		v.keys = make(map[keyCacheKey][]byte)
	}
	v.keys[ck] = k
	v.mu.Unlock()
	return k
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
