// Package server wires the DynamoDB and DynamoDB Streams JSON API (package
// protocol, request and response structs of package api) to the catalog
// and the engine.
//
// # Features
//
// Each part of the API is a Feature registered from an init function in
// its own file, so that parallel work does not touch shared files:
//
//	control.go      OrderControl   CreateTable, DescribeTable, UpdateTable, DeleteTable,
//	                               ListTables, TagResource, UntagResource,
//	                               ListTagsOfResource, DescribeLimits, DescribeEndpoints
//	items.go        OrderItems     PutItem, GetItem, UpdateItem, DeleteItem
//	query.go        OrderQuery     Query
//	scan.go         OrderQuery     Scan
//	batch.go        OrderBatch     BatchGetItem, BatchWriteItem
//	transact.go     OrderTransact  TransactWriteItems, TransactGetItems (package txn)
//	indexes.go      OrderIndexes   LSI/GSI hook, GSI backfill and drop  (package index)
//	ttl.go          OrderTTL       UpdateTimeToLive, DescribeTimeToLive, TTL hook, sweep (package ttl)
//	streams.go      OrderStreams   ListStreams, DescribeStream, GetShardIterator, GetRecords
//	backup.go       OrderBackup    CreateBackup, DescribeBackup, ListBackups, DeleteBackup, RestoreTableFromBackup,
//	                               Update/DescribeContinuousBackups, RestoreTableToPointInTime, journal hook (package backup)
//	throttle.go     OrderThrottle  RCU/WCU throttling interceptor when Config.Throttle is set (package throttle)
//	partiql.go      OrderPartiQL   ExecuteStatement, BatchExecuteStatement, ExecuteTransaction (packages partiql, partiql/exec)
//
// A feature file looks like:
//
//	func init() {
//		RegisterFeature(Feature{Name: "query", Order: OrderQuery, Setup: func(s *Server) error {
//			s.Handle("Query", protocol.TypedPrecheck(pre, impl))
//			return nil
//		}})
//	}
//
// New runs the features in Order. Setup registers handlers with Handle
// (DynamoDB) or HandleStreams (DynamoDB Streams), mutation hooks with
// s.Engine.AddHook (hooks run in feature order: indexes, then TTL, then
// streams, after the built-in statistics hook), catalog hooks with
// s.Catalog.SetIndexHooks, and background job handlers on the jobs
// registry passed by cmd/dynafdb. Registering a target twice panics.
//
// Every operation of the API model that no feature registers is answered
// by unimplemented.go: 400 UnknownOperationException "An unknown operation
// was requested.", as DynamoDB Local does for what it lacks. That file is
// the single list of missing operations; a new handler takes precedence
// at once, and its operation must then be removed from that list
// (TestUnimplementedList).
//
// # Decoding and validation order
//
// Handlers use protocol.Typed, or protocol.TypedPrecheck for the single-item
// operations, Query and Scan: the service checks other members before it
// reports an attribute value that does not decode, and all of that before it
// looks the table up (package engine, request.go). Validation messages come
// from the catalog and engine packages; the measured suite
// (test/conformance) decides them, DynamoDB Local is the fast check.
//
// # Interception (Intercept)
//
// Every handler registered with Handle or HandleStreams, and every
// unimplemented operation, runs inside one wrapper (intercept.go) that:
//
//   - builds a Call: operation, service, request ID, principal, remote
//     address, raw request, start time and request size; Call.Tables()
//     (sorted, unique: TableName, RequestItems keys, TransactItems
//     members, table of ResourceArn or StreamArn, table of each PartiQL
//     statement) and Call.Index() are read leniently from the body on
//     first use;
//   - puts a capacity.Recorder in the context (Call.Capacity): the engine
//     and package txn record there what each operation really consumed,
//     read or write units per table and index, whether or not the client
//     asked for ConsumedCapacity (failed conditional writes included);
//   - sets the request's FDB retry deadline (fdbx.WithRetryDeadline: start
//     plus the DB's retry budget), shared by all the request's transactions;
//   - runs the Before hooks (Order ascending; one may refuse the request
//     with a *protocol.Error, the handler then does not run), the handler,
//     encodes the response itself to know its size, and runs every After
//     hook (reverse order, always: refusal, error, panic) with End,
//     Status, ResponseBytes, Err (the *protocol.Error sent) and Cause (the
//     non-protocol error behind it);
//   - maps a spent retry budget (*fdbx.RetryError) to 503
//     ServiceUnavailable (RetryExhausted), which the SDKs retry; other
//     non-protocol errors stay InternalServerError, logged by protocol.
//
// Requests rejected before a handler (unknown target, bad JSON, failed
// authentication) do not reach interceptors: protocol.Metrics
// (Config.Metrics) sees them. Orders: InterceptObserve (10) for metrics
// and traces, outermost; InterceptAdmit (20) for throttling. A feature
// registers its interceptor from its own file:
//
//	func init() {
//		RegisterFeature(Feature{Name: "throttle", Order: OrderThrottle, Setup: func(s *Server) error {
//			s.Intercept(Interceptor{Name: "throttle", Order: InterceptAdmit,
//				Before: func(ctx context.Context, c *Call) (context.Context, error) {
//					if !buckets.Allow(c.Tables(), c.Operation) {
//						return nil, protocol.NewProvisionedThroughputExceededException("")
//					}
//					return nil, nil
//				},
//				After: func(ctx context.Context, c *Call) {
//					for _, u := range c.Capacity.Usage() {
//						buckets.Debit(u.Consumed.TableName, u.Kind, u.Consumed)
//					}
//				}})
//			return nil
//		}})
//	}
//
// Config.Interceptors adds interceptors at New, before the features.
//
// # Authentication
//
// Config.Auth is "none" (development), "signed" or "sigv4": with sigv4,
// signatures are verified by package sigv4 against the access keys stored
// in the catalog (catalog.CredentialStore, cached 10 s; created with
// dynafdbctl keys create). Config.SigningRegion restricts the accepted
// region; empty accepts any (cmd/dynafdb sets it to -region in every mode:
// one cell, the -cells router through placement.Config.SigningRegion, the
// -peer-regions front through NewAuthenticator). sigv4 authenticates and
// does not authorize: a valid key may call every operation on every
// table, and Principal.Data is not read. "signed" (AuthSigned, auth_signed.go) behaves
// like DynamoDB Local: a request without an Authorization header gets
// MissingAuthenticationTokenException, any key and signature are accepted;
// test/conformance needs it for the rows that send unsigned requests.
//
// stringbool.go registers the boolean members DynamoDB also reads from a
// JSON string (protocol.RegisterStringBool: SSESpecification.Enabled).
// conf_misc_test.go holds the answers found by the external suites outside
// PartiQL (transactions, expression sizes, table ARNs, stream forms).
//
// # Several cells (package placement)
//
// Dispatch (dispatch.go) runs a handler, interceptors included, without
// the HTTP layer, for a router that authenticated the request already;
// NewAuthenticator builds the authenticator of an auth mode for it.
//
// # Global tables (package globaltables)
//
// globaltables.go registers the eight global tables operations in every
// mode. Without Config.GlobalTables (the default) they answer
// UnknownOperationException before the body is read, as unimplemented.go
// did; with it, the cell is attached to the region group (catalog hooks,
// jobs, handlers) and an interceptor (InterceptGlobalTables) refuses what
// a STRONG table does not support before the handler runs.
package server
