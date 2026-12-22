package server

import (
	"context"
	"net/http"
	"strings"

	"github.com/qneyrat/dynafdb/internal/sigv4"
)

// AuthSigned requires every request to carry a SigV4 Authorization header
// (or a presigned X-Amz-Signature) but checks neither the key nor the
// signature, as DynamoDB Local does: an unsigned request is answered
// MissingAuthenticationTokenException "Request is missing Authentication
// Token" (the real service's message; Local says "Request must contain
// either a valid (registered) AWS access key ID or X.509 certificate."),
// after the pre-authentication JSON check. Meant for the external suites
// (test/conformance), whose unsigned-request rows need it; -auth none
// accepts unsigned requests.
const AuthSigned = "signed"

// signedAnyKey is the Authenticator of AuthSigned.
type signedAnyKey struct{}

func (signedAnyKey) Verify(_ context.Context, r *http.Request, _ []byte) (sigv4.Principal, error) {
	h := strings.TrimSpace(r.Header.Get("Authorization"))
	if h == "" && r.URL.Query().Get("X-Amz-Signature") == "" {
		return sigv4.Principal{}, &sigv4.Error{Code: sigv4.CodeMissingAuthenticationToken, Message: sigv4.MsgMissingAuthenticationToken}
	}
	p := sigv4.Principal{Name: "signed"}
	if _, rest, ok := strings.Cut(h, "Credential="); ok {
		p.AccessKeyID, _, _ = strings.Cut(rest, "/")
	}
	return p, nil
}
