// This file holds the operation registry: X-Amz-Target to request and
// response types. The list itself is generated in registry_gen.go.

package api

import "sync"

// Service is the X-Amz-Target prefix of an API.
type Service string

// The two APIs dynafdb serves.
const (
	ServiceDynamoDB Service = "DynamoDB_20120810"
	ServiceStreams  Service = "DynamoDBStreams_20120810"
)

// Operation describes one API operation.
type Operation struct {
	Service Service
	// Name is the operation name, such as "GetItem".
	Name string
	// NewInput returns a pointer to a new, empty request struct (*GetItemInput).
	NewInput func() any
	// NewOutput returns a pointer to a new, empty response struct (*GetItemOutput).
	NewOutput func() any
}

// Target returns the X-Amz-Target header value of o, such as
// "DynamoDB_20120810.GetItem".
func (o Operation) Target() string { return string(o.Service) + "." + o.Name }

// Operations returns every operation of the registry, DynamoDB first, in
// alphabetical order within each service. The caller may modify the slice.
func Operations() []Operation { return append([]Operation(nil), operations...) }

var byTarget = sync.OnceValue(func() map[string]Operation {
	m := make(map[string]Operation, len(operations))
	for _, o := range operations {
		m[o.Target()] = o
	}
	return m
})

// LookupOperation returns the operation for an X-Amz-Target header value. The
// match is exact and case-sensitive, as in DynamoDB Local, which answers (see
// testdata/oracle_targets.json):
//
//   - a known prefix with an unknown or wrongly cased operation
//     ("DynamoDB_20120810.listtables", "DynamoDBStreams_20120810.ListTables"):
//     400 UnknownOperationException "An unknown operation was requested.";
//   - an unknown or wrongly cased prefix ("dynamodb_20120810.ListTables"):
//     400 InvalidAction "The action or operation requested is invalid. Verify
//     that the action is typed correctly.".
func LookupOperation(target string) (Operation, bool) {
	o, ok := byTarget()[target]
	return o, ok
}
