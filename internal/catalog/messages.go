package catalog

import "github.com/qneyrat/dynafdb/internal/protocol"

// Messages of the control plane, word for word from DynamoDB Local
// (testdata/oracle_*.json) unless marked otherwise.
const (
	MsgInvalidName = "Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'"
	// MsgTableNotFound is the service's text (DynamoDB Local: "Cannot do
	// operations on a non-existent table"); see NotFound and TableNotFound.
	MsgTableNotFound   = "Requested resource not found"
	MsgTableExists     = "Cannot create preexisting table"
	MsgNoKeySchema     = "No defined key schema.  A key schema containing at least a hash key must be defined for all tables"
	MsgNoAttributes    = "No Attribute Schema Defined"
	MsgKeySchemaTooBig = "Key Schema too big.  Key Schema must at most consist of the hash and range key of a table"
	MsgNoHashKey       = "No Hash Key specified in schema.  All Dynamo DB tables must have exactly one hash key"
	MsgTooManyHashKeys = "Too many hash keys specified.  All Dynamo DB tables must have exactly one hash key"
	// Multi-attribute GSI keys.
	MsgTooManyGSIHashKeys  = "Too many partition keys. GSI can have at most 4 partition keys"
	MsgTooManyGSIRangeKeys = "Too many sort keys. GSI can have at most 4 sort keys"
	MsgKeyOrder            = "Invalid key order. Hash Key must be specified first in key schema, Range Key must be specifed second"
	MsgSameKeyName         = "Two keys can not have the same name"
	MsgHashNotDefined      = "Hash Key not specified in Attribute Definitions.  Type unknown."
	MsgRangeNotDefined     = "Range Key not specified in Attribute Definitions.  Type unknown."
	MsgAttrCountMismatch   = "The number of attributes in key schema must match the number of attributes defined in attribute definitions."
	MsgDuplicateAttr       = "Cannot have two attributes with the same name"
	MsgAttrTypeEnum        = "Member must satisfy enum value set: [B, N, S]"
	MsgAttrNameMissing     = "Attribute name must be specified."
	MsgAttrTypeMissing     = "Invalid Attribute value. Must contain exactly one of the supported datatypes."
	MsgKeyTypeMissing      = "One or more keys is not specified as being hash or range."
	MsgKeyNameLength       = "Names of key attributes and attributes projected into an index must be between 1 and 255 characters, inclusive"

	MsgNoProvisioned        = "No provisioned throughput specified for the table"
	MsgNoProvisionedGSI     = "No provisioned throughput specified for the global secondary index"
	MsgThroughputAtLeast1   = "Table read and write throughput must be at least 1, and cannot be null"
	MsgThroughputTooHigh    = "Cannot increase provisioned throughput to more than 40,000 units per table"
	MsgThroughputUnchanged  = "The requested throughput value equals the current value"
	MsgStreamEnabledNull    = "Stream StreamEnabled was null"
	MsgStreamViewMissing    = "Invalid StreamViewType: Stream ViewType must not be null or empty when enabling streams."
	MsgStreamViewWhenOff    = "Invalid StreamViewType: Stream StreamEnabled was false but a StreamViewType was present."
	MsgStreamAlreadyEnabled = "Table already has an enabled stream"
	MsgStreamNotEnabled     = "Table has no stream to disable"

	MsgLSIOnHashTable    = "Local Secondary indices are not allowed on hash tables, only hash and range tables"
	MsgLSISameHash       = "Local Secondary indices must have the same hash key as the main table"
	MsgLSINoRange        = "Local secondary indices must have a range key"
	MsgLSIRangeUndefined = "Local Secondary Index range key not specified in Attribute Definitions.Type unknown."
	MsgTooManyLSI        = "Cannot have more than 5 local secondary indexes per table"
	MsgTooManyGSI        = "GlobalSecondaryIndex count exceeds the per-table limit"
	MsgGSIListEmpty      = "GSI list is empty/invalid"
	MsgDupLSI            = "Two local secondary indices have the same name"
	MsgDupGSI            = "Two global secondary indices have the same name"
	MsgLSIGSISameName    = "Local Secondary Indices AND Global Secondary Indices must have different names"
	MsgNoProjection      = "Indexes must have a projection specified"
	MsgProjectionType    = "Projection type must be INCLUDE, ALL, or KEYS_ONLY"
	MsgIncludeNeedsAttrs = "If Projection type INCLUDE is specified, some non-key attributes to include in the projection must be specified as well"
	MsgNonKeyNotInclude  = "No attributes should be specified to be projected unless projection type is INCLUDE"
	// MsgTooManyProjected is DynamoDB Local's text for more than 100
	// projected non-key attributes in total (sic: it says 20 and LSI).
	MsgTooManyProjected = "No more than 20 attributes per table can be projected into Local Secondary Indices"

	MsgNothingToUpdate      = "Nothing to update"
	MsgGSIUpdateNull        = "Update global secondary index action is null"
	MsgGSIOneUpdatePerIndex = "Only one global secondary index update per index is allowed simultaneously."
	MsgGSIInvalidName       = "Invalid global secondary index name"
	MsgGSIOneOnline         = "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table"
	MsgIndexBeingCreated    = "Attempt to change a resource which is still in use: Index is being created."
	MsgIndexExists          = "Attempting to create an index which already exists"
	MsgAttrRedefined        = "invalid attribute, SchemaElement redefined should be of same type as previously defined"
	MsgIndexNotBackfilling  = "Attempt to change a resource which is still in use: Index is being created but not backfilling."
	MsgDeletionProtected    = "Resource cannot be deleted as it is currently protected against deletion. Disable deletion protection first."
	MsgListTablesLimitMin   = "Limit must be greater than or equal to 1"
	MsgListTablesLimitMax   = "Limit in ListTables must be <= 100"
)

func validation(msg string) error { return protocol.NewValidationException(msg) }

// NotFound is the ResourceNotFoundException of the data plane (items,
// batches, transactions, PartiQL) for a missing table: it does not name it.
func NotFound() error { return protocol.NewResourceNotFoundException(MsgTableNotFound) }

// TableNotFound is the ResourceNotFoundException of the control plane for a
// missing table.
func TableNotFound(name string) error {
	return protocol.NewResourceNotFoundException(MsgTableNotFound + ": Table: " + name + " not found")
}

// enumErr is the real service's message for a value outside an enum (not
// observable on DynamoDB Local, which answers 500 or accepts the value).
func enumErr(value, member, set string) error {
	return validation("1 validation error detected: Value '" + value + "' at '" + member + "' failed to satisfy constraint: Member must satisfy enum value set: [" + set + "]")
}
