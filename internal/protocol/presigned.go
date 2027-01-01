package protocol

import (
	"net/http"
	"net/url"
	"strings"

	"github.com/qneyrat/dynafdb/internal/sigv4"
)

// A request signed in its Authorization header whose query string also has
// the X-Amz-Algorithm of a presigned URL is refused before its key is looked
// up (Amazon DynamoDB, measured by the ExtendDB suite,
// tests/test_presigned_query_with_header.py). The item operations, when the
// header holds a whole credential, look for the parameter in the query as it
// is sent and say what they found; the others, and a header without a
// credential, decode the query first and answer without a message. The other
// parameters of a presigned URL change nothing. The other item operations are
// taken to answer as GetItem and PutItem, the two measured.

const (
	algorithmParam = "X-Amz-Algorithm"
	msgFoundBoth   = "Found both '" + algorithmParam + "' as a query-string param and 'Authorization' as HTTP header."
)

var itemOperations = map[string]bool{
	"GetItem": true, "PutItem": true, "UpdateItem": true, "DeleteItem": true, "Query": true, "Scan": true,
	"BatchGetItem": true, "BatchWriteItem": true, "TransactGetItems": true, "TransactWriteItems": true,
	"ExecuteStatement": true, "BatchExecuteStatement": true, "ExecuteTransaction": true,
}

// checkPresigned refuses such a request; svc and op are those of its target.
func checkPresigned(r *http.Request, svc Service, op string) error {
	auth := strings.Trim(r.Header.Get("Authorization"), " \t")
	// An algorithm in another case has its own refusal (package sigv4).
	if r.URL.RawQuery == "" || len(r.Header.Values("Authorization")) == 0 || len(auth) >= 5 && strings.EqualFold(auth[:5], "AWS4-") && auth[:5] != "AWS4-" {
		return nil
	}
	asSent := svc == ServiceDynamoDB && itemOperations[op] && wholeCredential(auth)
	found, malformed := false, false
	for _, p := range strings.Split(r.URL.RawQuery, "&") {
		name, _, _ := strings.Cut(p, "=")
		if !asSent {
			if _, err := url.QueryUnescape(p); err != nil {
				malformed = true
				continue
			}
			name, _ = url.QueryUnescape(name)
		}
		found = found || name == algorithmParam
	}
	switch {
	case found && asSent:
		return &Error{Type: NSCoralService + sigv4.CodeInvalidSignature, Message: msgFoundBoth, Status: http.StatusBadRequest}
	case malformed:
		return &Error{Type: NSCoralService + "InvalidQueryStringException", Status: http.StatusBadRequest}
	case found:
		return &Error{Type: NSCoralService + sigv4.CodeInvalidSignature, Status: http.StatusBadRequest}
	}
	return nil
}

// wholeCredential reports whether an Authorization header names a credential
// of five fields (key, date, region, service, terminator).
func wholeCredential(auth string) bool {
	_, c, ok := strings.Cut(auth, "Credential=")
	if i := strings.IndexAny(c, ", \t"); i >= 0 {
		c = c[:i]
	}
	return ok && strings.Count(c, "/") == 4 && c[0] != '/'
}
