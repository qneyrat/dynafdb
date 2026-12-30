package protocol

// stringBools are the JSON strings Amazon DynamoDB reads as a boolean, in
// lower case; any other string in a boolean member is a
// SerializationException. The ExtendDB suite measured "true", "TRUE", "T" and
// "1", "false", "no" and "0", and "on", "x" and "" refused
// (tests/test_query_value_shapes.py, tests/test_table_enum_members.py,
// tests/python/test_batch.py); "yes", "y", "n" and "f" are taken as their
// counterparts.
var stringBools = map[string]bool{
	"true": true, "t": true, "1": true, "yes": true, "y": true,
	"false": false, "f": false, "0": false, "no": false, "n": false,
}
