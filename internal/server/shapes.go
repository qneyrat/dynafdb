package server

import (
	"reflect"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// The structures of a BatchWriteItem entry, as the service's reader treats
// them.
func init() {
	protocol.RegisterShape(reflect.TypeFor[api.WriteRequest](), protocol.Shape{Positional: true})
	protocol.RegisterShape(reflect.TypeFor[api.PutRequest](), protocol.Shape{Required: "Item"})
	protocol.RegisterShape(reflect.TypeFor[api.DeleteRequest](), protocol.Shape{Required: "Key"})
}
