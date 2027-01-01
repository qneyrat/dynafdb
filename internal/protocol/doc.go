// Package protocol serves the DynamoDB and DynamoDB Streams JSON 1.0 wire
// protocol over HTTP, so that unmodified AWS SDKs work with an endpoint
// override.
//
// # API
//
//   - Server (NewServer, Config) is an http.Handler. Register binds a full
//     X-Amz-Target ("DynamoDB_20120810.PutItem",
//     "DynamoDBStreams_20120810.GetRecords") to a Handler.
//   - Handler receives a *Request (operation, body, verified Principal,
//     request ID; also available through RequestFromContext) and returns the
//     response value or an error. Typed wraps a func(ctx, *In) (Out, error)
//     and decodes the body with Unmarshal; TypedPrecheck adds the checks
//     DynamoDB runs before rejecting an invalid attribute value (InvalidMember
//     finds the member at fault, OlderChecks the bodies the service answers
//     with its older checks).
//   - Constraints builds the API model's messages ("1 validation error
//     detected: Value at 'Limit' failed to satisfy constraint: ...");
//     WithValidationPrefix adds the prefix to another ValidationException.
//   - Unmarshal decodes a body into a typed struct with the service's two
//     readers: member names are case sensitive, unknown members ignored, types
//     strict. CheckSyntax is the pre-authentication well-formedness check.
//     MemberKeys and BodyKeys give the keys of a map member in the order the
//     body has them.
//   - Request.Body is always JSON: the server rewrites once what the looser
//     grammar lets through (StrictBody). What reads a request ahead of its
//     handler (routing, throttling, refusals) uses Peek, which picks the same
//     members as Unmarshal; encoding/json into a struct would not.
//   - Error is a DynamoDB error (full __type, message, HTTP status, extra
//     members). There is one constructor per DynamoDB, DynamoDB Streams and
//     protocol error (NewValidationException, NewResourceNotFoundException,
//     NewConditionalCheckFailedException with optional Item,
//     NewTransactionCanceledException with CancellationReasons, ...).
//     AsError and IsError look an *Error up in an error chain.
//   - Authenticator (implemented by *sigv4.Verifier) verifies requests; a nil
//     Config.Auth disables authentication for development. Metrics observes
//     each request; Config.Logger (log/slog) logs them.
//
// # Pipeline
//
// Order observed on the real endpoint (https://dynamodb.us-east-1.amazonaws.com,
// 2026-12-21, golden testdata/real_preauth.json and real_preauth_adv.json,
// generators tmp/protocol/gen_protocol_golden.py and
// tmp/verif/gen_preauth_adv.py):
//
//  1. Every response carries x-amzn-RequestId; every response with a body
//     carries x-amz-crc32 (CRC32 IEEE of the body, in decimal), which the
//     SDKs verify.
//  2. Health checks: GET / (without query: "/?x=1" and "/?" are 404), and
//     GET /ping or /sping (any query): 200 text/plain "healthy: <Host> ".
//     /health, any method: 200 text/plain, empty, without x-amz-crc32.
//  3. Any other method or path, or a Content-Type whose media type (the part
//     before the first ';', trimmed, any case; parameters are not parsed, so
//     "; charset" or ";;" pass) is not application/x-amz-json-1.0 or
//     application/json: 404 with an HTML "Page Not Found" page. A POST on
//     any path is served. With application/json the responses use that
//     content type too. With a repeated header, the first value counts.
//  4. Body over 16 MiB: 413 with an empty body.
//  5. X-Amz-Target not registered (matching is case sensitive after trimming
//     spaces and tabs, missing target included): UnknownOperationException
//     without message.
//  6. Malformed JSON (CheckSyntax, a looser grammar mapped case by case in
//     testdata/real_syntax.json): SerializationException without message.
//     An empty body, "null", "[]", "[1 2]", "01" or trailing data pass this
//     step; a body of whitespace only does not. After authentication an empty
//     body gets the same answer, the others are read (Unmarshal).
//  7. An Authorization header beside the X-Amz-Algorithm of a presigned URL:
//     InvalidSignatureException, or InvalidQueryStringException when the query
//     cannot be decoded (presigned.go).
//  8. Authentication (sigv4 errors keep their name and message;
//     MissingAuthenticationTokenException says "Missing Authentication
//     Token" for Streams targets, as streams.dynamodb does).
//  9. The handler. Panics and non-*Error errors become InternalServerError
//     (500) and are logged.
//
// # Error format
//
// Namespaces: com.amazon.coral.service for protocol and auth errors (real
// endpoint), com.amazon.coral.validate for ValidationException (DynamoDB
// Local and AWS documentation), com.amazon.coral.availability for
// ThrottlingException and ServiceUnavailable, com.amazonaws.dynamodb.v20120810
// for modeled DynamoDB and Streams errors. The message key is "Message" for
// TransactionCanceledException, TransactionInProgressException,
// IdempotentParameterMismatchException (the service model), AccessDeniedException
// and SerializationException, "message" elsewhere.
//
// # Divergences from the real endpoint
//
//   - One dynafdb endpoint serves both APIs; the real dynamodb and
//     streams.dynamodb hosts each answer UnknownOperationException to the
//     other API's targets, and the streams host answers 404 on /health.
//   - A lower-case method ("post") or a repeated Authorization header gets
//     an HTML 400 from the real front end; here the method is 404 and the
//     first header wins.
//   - A body that passes CheckSyntax without being JSON is read as the service
//     reads it where that was measured ("01" is 1, "1." is 1); "1.2.3" (1.2
//     here) and "\uZZZZ" (U+FFFD here) were not.
//
// # Divergences from DynamoDB Local
//
// DynamoDB Local (testdata/local_errors.json) is only a fallback; where it
// disagrees with the real endpoint we follow the real one:
//   - Local writes "Message" in every error and the v20120810 namespace for
//     UnknownOperationException and the auth errors.
//   - Local answers 500 InternalFailure for a missing target, malformed JSON,
//     a GET, or a wrong JSON type; the real service answers as above.
//   - Local accepts any Content-Type and method, and omits x-amz-crc32 on
//     errors.
//   - Local coerces "5" to a number, 123 or true to a string and "true" or 1
//     to a boolean; the service, and Unmarshal, only read some strings as a
//     boolean (types.ParseBool).
//   - Local answers 500 InternalFailure to an empty or whitespace-only body
//     (after authentication), the service a SerializationException.
//
// Found by the external suites (test/conformance):
//
//   - A structure registered with RegisterShape (shapes.go) may be sent as an
//     array of nulls, or needs a member for the first reader: the entries of
//     BatchWriteItem.
//   - Error bodies: __type, the extra members (Item, CancellationReasons,
//     ...), then the message; a cancellation reason is Code, Item, Message
//     (Amazon DynamoDB, ExtendDB suite, tests/test_error_message_key.py).
//
// testdata/local_seam.json holds request bodies sent to Local and decoded
// here with Unmarshal into the api input structs, with the real types.AV:
// invalid attribute values give the same ValidationException and message
// (ExpressionAttributeValues entries included), JSON type errors a
// SerializationException, even when an invalid attribute value comes first
// in the body.
//
// Handler and WithRequest (dispatch.go) let a front serving several
// Servers (package placement) call a registered handler directly.
package protocol
