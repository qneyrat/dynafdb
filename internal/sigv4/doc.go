// Package sigv4 verifies AWS Signature Version 4 on incoming HTTP requests,
// server side, the way DynamoDB does.
//
// Only the header form is supported:
//
//	Authorization: AWS4-HMAC-SHA256 Credential=AKID/20261221/us-east-1/dynamodb/aws4_request,
//	               SignedHeaders=content-type;host;x-amz-date;x-amz-target,
//	               Signature=<64 hex digits>
//
// Presigned URLs (X-Amz-Signature in the query), SigV4a and chunked payload
// signing are not supported: no DynamoDB SDK uses them.
//
// # API
//
//   - Verifier checks a request and returns the Principal that owns the
//     access key. Verify takes the request body as bytes because the caller
//     has already read it (with its own size limit).
//   - CredentialStore maps an access key ID to its secret and Principal.
//     Return ErrUnknownAccessKey (possibly wrapped) for an unknown or disabled
//     key. StaticStore is an in-memory implementation for development and
//     tests.
//   - Error carries the DynamoDB error name (Code) and the exact message.
//     Every verification failure is an *Error; any other error comes from the
//     CredentialStore and should become an InternalServerError.
//   - ParseAuthorization, ParseDate, SigningKey, CanonicalRequest and
//     StringToSign expose the building blocks.
//
// # Order of checks and messages
//
// The order and the messages were observed on the real endpoint
// https://dynamodb.us-east-1.amazonaws.com on 2026-12-21 with dummy
// credentials (golden files testdata/real_auth_errors.json and
// testdata/real_auth_errors_adv.json, generators
// tmp/protocol/gen_sigv4_golden.py and tmp/verif/gen_sigv4_adv.py).
// DynamoDB Local does not verify signatures, so it is not a reference here.
//
//  1. The header is trimmed; its first token (up to a space, tab or comma)
//     is the algorithm. A header that does not start with "AWS4-" is a
//     MissingAuthenticationTokenException "Request is missing Authentication
//     Token" (DynamoDB Streams says "Missing Authentication Token"; package
//     protocol rewrites it), except: a header starting with "aws4-" in
//     another case is an IncompleteSignatureException "Algorithm must start
//     with 'AWS4-'; got '<header>'", and "Bearer <params>" (any case) is
//     parsed like SigV4 up to step 6.
//  2. Parameters are separated by runs of spaces, tabs and commas. One
//     without '=' ("Credential = x", "host; x-amz-date"):
//     IncompleteSignatureException "Invalid key=value pair (missing
//     equal-sign) in Authorization header (hashed with SHA-256 and encoded
//     with Base64): '<b64(sha256(header))>'."
//  3. Missing (or empty) Credential and Signature, missing SignedHeaders
//     (names are case sensitive) and a missing date are reported together in
//     one IncompleteSignatureException, followed by "(Hashed with SHA-256 and
//     encoded with Base64) Authorization=<hash>". X-Amz-Date wins over Date,
//     even when empty (then the date is missing).
//  4. A date ParseDate rejects: IncompleteSignatureException "Date must be in
//     ISO-8601 'basic format'. Got '<date>'. ...". ParseDate is lenient like
//     the real parser (extended format, missing seconds, fractions, offsets,
//     day 0 and February 30 are accepted and normalised).
//  5. Clock skew over 15 minutes: InvalidSignatureException "Signature
//     expired: ..." or "Signature not yet current: ...", with the normalised
//     UTC date.
//  6. Neither host nor :authority in SignedHeaders (any case):
//     InvalidSignatureException. Then a Bearer header stops with
//     MissingAuthenticationTokenException "Missing Authentication Token".
//  7. An algorithm other than AWS4-HMAC-SHA256 (compared ignoring case):
//     IncompleteSignatureException "Unsupported AWS 'algorithm': '<alg>'. ".
//  8. A Credential without exactly 5 slash-separated parts (trailing empty
//     parts dropped, as Java's String.split does): IncompleteSignatureException.
//  9. Region, service and terminator of the scope (case sensitive) and the
//     scope date (against the normalised UTC date), accumulated in one
//     InvalidSignatureException.
//  10. Unknown access key (including an empty one): UnrecognizedClientException
//     "The security token included in the request is invalid."
//  11. An X-Amz-Target header that is not in SignedHeaders:
//     InvalidSignatureException "'X-Amz-Target' must be a 'SignedHeader' in
//     the AWS Authorization." The target selects the operation, so a
//     captured request signed without it could be replayed as another
//     operation (GetItem turned into DeleteItem). This is dynafdb's own rule
//     and message: the real service does not refuse such a request before
//     the key lookup (the golden cases that get that far send an unsigned
//     X-Amz-Target and get step 10), and what it does after could not be
//     observed.
//     aws-sdk-go-v2 signs every header but a few such as User-Agent, and
//     botocore signs X-Amz-Target too (testdata/botocore_signed.json). No other
//     header is required: X-Amz-Date (or Date) is in the string to sign
//     whatever SignedHeaders says, the body hash always is, and
//     Content-Type only picks the response media type.
//  12. Signature mismatch: InvalidSignatureException "The request signature
//     we calculated does not match the signature you provided. Check your
//     AWS Secret Access Key and signing method. Consult the service
//     documentation for details." This last message could not be observed
//     without real credentials; it is the documented AWS message.
//
// Not followed: the real service also accepts query-string (presigned)
// authentication, which is not supported here (a request without
// Authorization header is a missing token whatever its query; package protocol
// refuses the two together), and its front
// end rejects a repeated Authorization header with an HTML 400 (net/http
// keeps the first one).
//
// # Canonical request
//
// The canonical request follows the AWS documentation and the aws-sdk-go-v2
// and botocore signers (both are checked by the tests): the URI path is
// escaped twice (non-S3 rule), the query is sorted by key then value, header
// names are lower-cased, values trimmed with inner runs of spaces collapsed,
// repeated headers joined with ','. Host (and :authority, which DynamoDB
// accepts in place of host in SignedHeaders) comes from http.Request.Host and
// Content-Length from http.Request.ContentLength when the header map lacks
// them (net/http moves them out). The payload hash is always computed from
// the body: a client sending x-amz-content-sha256: UNSIGNED-PAYLOAD fails the
// comparison instead of skipping body integrity.
//
// Derived signing keys are cached per (secret, date, region, service).
//
// X-Amz-Security-Token (temporary credentials) is not interpreted: there is
// no STS. It is covered by the signature when signed, and a request carrying
// one is accepted if its access key is in the store.
package sigv4
