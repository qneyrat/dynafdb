package server

import (
	"reflect"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// SSESpecification.Enabled may be sent as a string ("TRUE", "no"), read
// as Java's Boolean.parseBoolean reads it (protocol.RegisterStringBool).
func init() {
	protocol.RegisterStringBool(reflect.TypeFor[api.SSESpecification](), "Enabled")
}
