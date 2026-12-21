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
// without editing it.
//
// # Decoding and validation order
//
// Handlers use protocol.Typed, or protocol.TypedPrecheck for single-table
// item operations (TableName, table existence and ReturnValues are checked
// before attribute values, as DynamoDB does). Validation messages come from
// the catalog and engine packages and are checked against DynamoDB Local.
//
// # Authentication
//
// Config.Auth is "none" (development) or "sigv4": signatures are verified
// by package sigv4 against the access keys stored in the catalog
// (catalog.CredentialStore, cached 10 s; created with dynafdbctl keys
// create). Config.SigningRegion restricts the accepted region; empty
// accepts any.
package server
