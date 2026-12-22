// Package api holds the request and response bodies of the DynamoDB API
// (version 20120810) and of the DynamoDB Streams API, as Go structs whose JSON
// encoding is the AWS JSON 1.0 wire format that unmodified AWS SDKs send and
// expect.
//
// # Contents
//
//   - One XxxInput and one XxxOutput struct per operation: 57 DynamoDB
//     operations (ops_dynamodb_gen.go) and the 4 DynamoDB Streams operations
//     DescribeStream, GetRecords, GetShardIterator and ListStreams
//     (ops_streams_gen.go). Five operations of recent models are left out:
//     SearchVectors, StartBulkPutItems, DescribeBulkOperation,
//     ListBulkOperations and CancelBulkOperation.
//   - The nested structures (TableDescription, ConsumedCapacity, Record, ...)
//     in shapes_gen.go and the enumerations (BillingMode, ProjectionType,
//     ReturnValue, Select, StreamViewType, ...) in enums_gen.go, each with
//     typed constants named as in aws-sdk-go-v2 (SelectAllAttributes,
//     ReturnValueAllOld, ...) and a Values method.
//   - The operation registry: Operations, LookupOperation and Operation, which
//     map an X-Amz-Target header ("DynamoDB_20120810.GetItem",
//     "DynamoDBStreams_20120810.GetRecords") to constructors of the request
//     and response structs.
//   - Unmarshal, which decodes a body like json.Unmarshal but matches member
//     names case-sensitively, as DynamoDB does ({"tablename":"t"} leaves
//     TableName nil). It is strict (a fractional Limit, trailing data or an
//     empty body fail) and returns encoding/json and types errors as they
//     are, so it suits tests and fixtures. Request bodies on the wire are
//     decoded by protocol.Unmarshal (protocol.Typed), which applies the
//     same name rule, follows DynamoDB's leniencies and returns the
//     SerializationException or ValidationException to send.
//   - Timestamp, the date type of the protocol, and Ptr.
//   - Global tables helpers (globaltables.go): the GlobalTableVersion
//     values, the aws:rep:* attribute names of version 2017.11.29, the
//     model's bounds on the replica and witness lists, Actions and Region on
//     the "exactly one action" unions (ReplicationGroupUpdate, ReplicaUpdate,
//     GlobalTableWitnessGroupUpdate) and GlobalTableARN. The wire structs are
//     all generated; semantics are in docs/global-tables.md.
//
// Field names, JSON names, types and enumeration values come from the
// aws-sdk-go-v2 models (service/dynamodb v1.76.2 and service/dynamodbstreams
// v1.50.2, the versions recorded in testdata/sdk_fields.json). JSON names are
// read from the SDK serialization code (schema member names); they equal the Go
// field names except in DynamoDB Streams records, whose members are
// lower-camel-case on the wire (eventID, eventName, eventVersion, eventSource,
// awsRegion, dynamodb, userIdentity).
//
// The DynamoDB Streams structures that are identical to their DynamoDB
// counterpart share one Go type (KeySchemaElement, KeyType, StreamViewType).
//
// # Presence rules
//
// DynamoDB tells an absent member from an empty one (a missing TableName and
// an empty one get different validation errors; Query always returns "Items",
// even empty, while GetItem omits "Item" when nothing matched). The structs
// keep that difference in both directions:
//
//   - Scalars and enumerations are pointers (*string, *int32, *int64, *bool,
//     *float64, *Select, ...) tagged omitzero: nil means absent. A JSON null
//     also decodes to nil.
//   - Nested structures are pointers tagged omitzero.
//   - Lists and maps are tagged omitzero: a nil slice or map is absent and is
//     not encoded; a non-nil empty one is encoded as [] or {}. Decoding "[]"
//     or "{}" gives a non-nil empty value, so validation can reject, for
//     example, an empty ExpressionAttributeNames.
//   - The few members the SDK models with a default and that only appear in
//     responses are plain values without omitzero, always encoded, as
//     DynamoDB does: QueryOutput.Count and ScannedCount, ScanOutput.Count and
//     ScannedCount, the ImportTableDescription counters (ErrorCount,
//     ImportedItemCount, ProcessedItemCount) and Endpoint.CachePeriodInMinutes.
//
// Use Ptr to fill pointer fields: Ptr(int32(10)), Ptr(ReturnValueAllOld).
//
// # Attribute values
//
// Attribute values use the shared types.AV, whose JSON encoding lives in
// package types. Items, keys, ExclusiveStartKey, LastEvaluatedKey and stream
// images are types.Item; ExpressionAttributeValues is types.Values, whose
// decoding names the faulty entry as DynamoDB does ("ExpressionAttributeValues
// contains invalid value: <reason> for key :v"); PartiQL parameters and legacy
// AttributeValueList are []types.AV; the single values of AttributeValueUpdate
// and ExpectedAttributeValue are *types.AV.
//
// # Dates
//
// The JSON 1.0 protocol sends dates as epoch seconds in a JSON number
// (CreationDateTime 1797849348.257). Timestamp encodes them with exactly three
// decimals, as DynamoDB Local does, and decodes any JSON number to the
// millisecond.
//
// # Numbers
//
// Double members (CapacityUnits, SizeEstimateRangeGB, ...) are Double, a
// float64 that encodes as DynamoDB does, with Java's Double.toString:
// "1.0", "0.5", "1.0E7" (DynamoDB Local, ConsumedCapacity). Go would write
// "1", which boto3 reads as an int.
//
// # Regenerating
//
// The *_gen.go files and testdata/sdk_fields.json are written by
// testdata/sdkgen, a separate Go module that imports the SDK so that dynafdb
// itself does not depend on it:
//
//	cd internal/api/testdata/sdkgen && go run . -gen ../.. -fields ../sdk_fields.json
//
// testdata/roundtrip is written from the botocore model, an independent
// second source, by testdata/fixtures.py; testdata/oracle holds request and
// response bodies captured from DynamoDB Local. The tests compare the structs
// with all three and need neither the SDK nor the oracle at run time.
package api
