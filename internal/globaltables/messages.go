package globaltables

import (
	"strconv"
	"strings"

	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Messages. No source gives the exact text of the global tables errors
// (DynamoDB Local does not implement them, the real service is not
// reachable): every message below is dynafdb's own, NOT VERIFIED, except
// where a comment cites a source (docs/global-tables.md §1).
const (
	invalid = "One or more parameter values were invalid: "

	MsgOneAction           = invalid + "Each replica update must contain exactly one action"
	MsgOneWitnessAction    = invalid + "Each witness update must contain exactly one action"
	MsgDisassociateAlone   = invalid + "Disassociate cannot be combined with other updates"
	MsgProtectionAlone     = invalid + "DisassociationProtectionEnabled cannot be combined with other updates"
	MsgOnePerRegion        = invalid + "Only one replica or witness update per Region is allowed"
	MsgCombined            = invalid + "ReplicaUpdates cannot be combined with other table updates"
	MsgConsistencyNoCreate = invalid + "MultiRegionConsistency can only be specified with a replica Create action"
	MsgModeChange          = invalid + "The consistency mode of a global table cannot be changed"
	MsgWitnessNotStrong    = invalid + "A witness can only be added to a global table with MultiRegionConsistency STRONG"
	MsgStrongParticipants  = invalid + "A multi-Region strongly consistent global table needs exactly three Regions: three replicas, or two replicas and one witness"
	MsgStrongAlreadyGlobal = invalid + "An existing global table cannot be converted to multi-Region strong consistency"
	// From the developer guide (page global-tables-mrsc), not a measured
	// answer.
	MsgStrongNoAdd        = invalid + "You cannot add replicas to an existing MRSC global table"
	MsgStrongRemoveAll    = invalid + "The replicas and the witness of a multi-Region strongly consistent global table can only be removed all together"
	MsgStrongTTL          = invalid + "Time to Live must be disabled on a table converted to multi-Region strong consistency"
	MsgStrongLSI          = invalid + "A table with local secondary indexes cannot be converted to multi-Region strong consistency"
	MsgStrongNotEmpty     = invalid + "dynafdb converts only empty tables to multi-Region strong consistency (moving a table with items between cells is not available yet)"
	MsgStrongNoCell       = invalid + "No multi-Region strongly consistent cell is configured for this Region"
	MsgStrongDelete       = invalid + "A replica of a multi-Region strongly consistent global table cannot be deleted: remove the other replicas and the witness first"
	MsgStrongTransactions = invalid + "Transactions are not supported on multi-Region strongly consistent global tables"
	// Text of docs/global-tables.md §9.6 (dynafdb's).
	MsgStrongTTLUpdate  = invalid + "Time to Live is not supported on multi-Region strongly consistent global tables"
	MsgStreamView       = invalid + "Streams of a global table replica must have the stream view type NEW_AND_OLD_IMAGES"
	MsgStreamDisable    = invalid + "Streams cannot be disabled on a replica of a multi-Region eventually consistent global table"
	MsgProtected        = invalid + "Disassociation protection is enabled on this replica: disable it first (DisassociationProtectionEnabled=false)"
	MsgNotGlobal        = invalid + "Table is not a global table"
	MsgDisassociateMode = invalid + "Disassociate is only supported on a multi-Region eventually consistent global table (version 2019.11.21)"
	MsgVersion2017      = invalid + "This table is a global table version 2017.11.29: use UpdateGlobalTable"
	MsgLocalDelete      = invalid + "The replica in the Region of the request cannot be removed by UpdateTable: use DeleteTable"
	MsgMixed            = invalid + "dynafdb cannot serve one request on both multi-Region strongly consistent global tables and other tables"
	MsgStrongCellOnly   = invalid + "A table of the multi-Region strongly consistent cell can only have multi-Region strongly consistent replicas"
	// docs/global-tables.md §4 (dynafdb's text).
	MsgMultiAccount = "Multi-account global tables are not supported"
	MsgBusy         = "Attempt to change a resource which is still in use: Table is being updated: "
)

func msgUnknownRegion(r string) string { return invalid + "Region " + r + " is not a known region" }
func msgReplicaExists(r string) string { return invalid + "A replica already exists in Region " + r }
func msgNoReplica(r string) string     { return invalid + "No replica exists in Region " + r }

// msgReplicaFailed refuses a ReplicaUpdates Update of a CREATION_FAILED
// replica (dynafdb's: DynamoDB's message is not known).
func msgReplicaFailed(r string) string {
	return invalid + "The replica in Region " + r + " is CREATION_FAILED: delete it, then create it again"
}

func msgDisassociateRegion(local string) string {
	return invalid + "Disassociate must name the Region of the request (" + local + ")"
}
func msgTableInRegion(name, r string) string {
	return invalid + "Table " + name + " already exists in Region " + r
}
func msgNotStrongRegion(r string) string {
	return invalid + "Region " + r + " does not serve the multi-Region strongly consistent cell of this Region"
}
func msgPeerDown(r string) string { return "Region " + r + " cannot be reached" }

func validation(msg string) error { return protocol.NewValidationException(msg) }

// constraints collects the request model's constraint violations, reported
// together ("1 validation error detected: ...", "N validation errors
// detected: a; b", ten at most), as internal/partiql/exec/constraints.go.
type constraints []string

const (
	consMinLen   = "Member must have length greater than or equal to "
	consMaxLen   = "Member must have length less than or equal to "
	consMinValue = "Member must have value greater than or equal to "
	consEnum     = "Member must satisfy enum value set: "
	consPattern  = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
)

func (c *constraints) add(value, path, cons string) {
	*c = append(*c, "Value '"+value+"' at '"+path+"' failed to satisfy constraint: "+cons)
}

func (c *constraints) null(path string) {
	*c = append(*c, "Value null at '"+path+"' failed to satisfy constraint: Member must not be null")
}

func (c *constraints) listMin(n int, min int, path string, render string) {
	if n < min {
		c.add(render, path, consMinLen+strconv.Itoa(min))
	}
}

func (c *constraints) enum(v *string, path string, set ...string) {
	if v == nil {
		return
	}
	for _, s := range set {
		if *v == s {
			return
		}
	}
	c.add(*v, path, consEnum+"["+strings.Join(set, ", ")+"]")
}

func (c *constraints) minInt(v *int64, path string, min int64) {
	if v != nil && *v < min {
		c.add(strconv.FormatInt(*v, 10), path, consMinValue+strconv.FormatInt(min, 10))
	}
}

func (c *constraints) requireStr(v *string, path string) {
	if v == nil {
		c.null(path)
	}
}

func (c constraints) err() error {
	if len(c) == 0 {
		return nil
	}
	if len(c) > 10 {
		c = c[:10]
	}
	if len(c) == 1 {
		return validation("1 validation error detected: " + c[0])
	}
	return validation(strconv.Itoa(len(c)) + " validation errors detected: " + strings.Join(c, "; "))
}

// tableName checks a GlobalTableName or TableName member (3 to 255
// characters of [a-zA-Z0-9_.-]), model order: null, length, pattern.
func (c *constraints) tableName(v *string, path string) {
	if v == nil {
		c.null(path)
		return
	}
	if len(*v) < 3 {
		c.add(*v, path, consMinLen+"3")
	}
	if len(*v) > 255 {
		c.add(*v, path, consMaxLen+"255")
	}
	for _, r := range *v {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '.' || r == '-') {
			c.add(*v, path, consPattern)
			break
		}
	}
}

func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
