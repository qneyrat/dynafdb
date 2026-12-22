// Package sigv4: error codes and messages returned to clients. See doc.go
// for where each message comes from.
package sigv4

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Error codes, as DynamoDB names them (the part after '#' in __type; the
// namespace is com.amazon.coral.service for all of them).
const (
	CodeMissingAuthenticationToken = "MissingAuthenticationTokenException"
	CodeIncompleteSignature        = "IncompleteSignatureException"
	CodeInvalidSignature           = "InvalidSignatureException"
	CodeUnrecognizedClient         = "UnrecognizedClientException"
)

// Messages that do not depend on the request.
const (
	MsgMissingAuthenticationToken = "Request is missing Authentication Token"
	// MsgMissingAuthenticationTokenShort is DynamoDB's message for a
	// "Bearer" Authorization header that passed the SigV4 parameter checks
	// (and DynamoDB Streams' message for any missing token).
	MsgMissingAuthenticationTokenShort = "Missing Authentication Token"
	MsgUnrecognizedClient              = "The security token included in the request is invalid."
	MsgSignatureMismatch               = "The request signature we calculated does not match the signature you provided. Check your AWS Secret Access Key and signing method. Consult the service documentation for details."
	MsgHostNotSigned                   = "'Host' or ':authority' must be a 'SignedHeader' in the AWS Authorization."
	// MsgTargetNotSigned is dynafdb's own message, modelled on
	// MsgHostNotSigned: the real service's answer to an unsigned
	// X-Amz-Target could not be observed (see doc.go, step 11).
	MsgTargetNotSigned = "'X-Amz-Target' must be a 'SignedHeader' in the AWS Authorization."
)

// ErrUnknownAccessKey is returned (possibly wrapped) by a CredentialStore when
// the access key does not exist or is disabled. Verify turns it into an
// UnrecognizedClientException.
var ErrUnknownAccessKey = errors.New("sigv4: unknown access key")

// Error is a verification failure to send back to the client.
type Error struct {
	// Code is the DynamoDB error name, one of the Code* constants.
	Code string
	// Message is the exact message DynamoDB sends.
	Message string
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

func newErr(code, msg string) *Error { return &Error{Code: code, Message: msg} }

// authHash is how DynamoDB quotes a bad Authorization header back: Base64 of
// its SHA-256, so that the secret parts never appear in logs.
func authHash(header string) string {
	sum := sha256.Sum256([]byte(header))
	return base64.StdEncoding.EncodeToString(sum[:])
}

func errMissingEqual(header string) *Error {
	return newErr(CodeIncompleteSignature, "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '"+authHash(header)+"'.")
}

func errIncomplete(problems []string, header string) *Error {
	var b strings.Builder
	for _, p := range problems {
		b.WriteString(p)
		b.WriteString(" ")
	}
	b.WriteString("(Hashed with SHA-256 and encoded with Base64) Authorization=")
	b.WriteString(authHash(header))
	return newErr(CodeIncompleteSignature, b.String())
}

func errUnsupportedAlgorithm(alg string) *Error {
	return newErr(CodeIncompleteSignature, "Unsupported AWS 'algorithm': '"+alg+"'. ")
}

func errBadDate(got string) *Error {
	return newErr(CodeIncompleteSignature, "Date must be in ISO-8601 'basic format'. Got '"+got+"'. See http://en.wikipedia.org/wiki/ISO_8601")
}

func errCredentialParts(cred string) *Error {
	return newErr(CodeIncompleteSignature, "Credential must have exactly 5 slash-delimited elements, e.g. keyid/date/region/service/term, got '"+cred+"'")
}

func errExpired(req, now time.Time, skew time.Duration) *Error {
	return newErr(CodeInvalidSignature, fmt.Sprintf("Signature expired: %s is now earlier than %s (%s - %s.)",
		req.Format(amzDateLayout), now.Add(-skew).Format(amzDateLayout), now.Format(amzDateLayout), skewText(skew)))
}

func errNotYetCurrent(req, now time.Time, skew time.Duration) *Error {
	return newErr(CodeInvalidSignature, fmt.Sprintf("Signature not yet current: %s is still later than %s (%s + %s.)",
		req.Format(amzDateLayout), now.Add(skew).Format(amzDateLayout), now.Format(amzDateLayout), skewText(skew)))
}

func skewText(d time.Duration) string {
	if d%time.Minute == 0 {
		return fmt.Sprintf("%d min", int(d/time.Minute))
	}
	return d.String()
}
