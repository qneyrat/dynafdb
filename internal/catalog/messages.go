package catalog

import "github.com/qneyrat/dynafdb/internal/protocol"

// Messages of the control plane, word for word from DynamoDB Local
// (testdata/oracle_*.json) unless marked otherwise.
const (
	// MsgTableNotFound is the service's text (DynamoDB Local: "Cannot do
	// operations on a non-existent table"); see NotFound and TableNotFound.
	MsgTableNotFound = "Requested resource not found"
	// Multi-attribute GSI keys.
	MsgTooManyGSIHashKeys  = "Too many partition keys. GSI can have at most 4 partition keys"
	MsgTooManyGSIRangeKeys = "Too many sort keys. GSI can have at most 4 sort keys"
	MsgKeyOrder            = "Invalid key order. Hash Key must be specified first in key schema, Range Key must be specifed second"

	MsgThroughputTooHigh    = "Cannot increase provisioned throughput to more than 40,000 units per table"
	MsgStreamAlreadyEnabled = "Table already has an enabled stream"
	MsgStreamNotEnabled     = "Table has no stream to disable"

	MsgTooManyGSI = "GlobalSecondaryIndex count exceeds the per-table limit of 20"

	MsgNothingToUpdate      = "Nothing to update"
	MsgGSIUpdateNull        = "Update global secondary index action is null"
	MsgGSIOneUpdatePerIndex = "Only one global secondary index update per index is allowed simultaneously."
	MsgGSIInvalidName       = "Invalid global secondary index name"
	MsgGSIOneOnline         = "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table"
	MsgIndexBeingCreated    = "Attempt to change a resource which is still in use: Index is being created."
	MsgIndexExists          = "Attempting to create an index which already exists"
	MsgIndexNotBackfilling  = "Attempt to change a resource which is still in use: Index is being created but not backfilling."
	MsgDeletionProtected    = "Resource cannot be deleted as it is currently protected against deletion. Disable deletion protection first."
	MsgListTablesLimitMin   = "Limit must be greater than or equal to 1"
	MsgListTablesLimitMax   = "Limit in ListTables must be <= 100"
)

func validation(msg string) error { return protocol.NewValidationException(msg) }

// NotFound is the ResourceNotFoundException of the data plane (items,
// batches, transactions, PartiQL) for a missing table: it does not name it.
func NotFound() error { return protocol.NewResourceNotFoundException(MsgTableNotFound) }

// TableExists is the ResourceInUseException of a creation under a name
// already taken.
func TableExists(name string) error {
	return protocol.NewResourceInUseException("Table already exists: " + name)
}

// TableNotFound is the ResourceNotFoundException of the control plane for a
// missing table.
func TableNotFound(name string) error {
	return protocol.NewResourceNotFoundException(MsgTableNotFound + ": Table: " + name + " not found")
}
