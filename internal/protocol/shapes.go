package protocol

import (
	"reflect"
	"sync"
)

// Shape says how the service's first reader treats a structure of the API
// model (Unmarshal, "Two readers"). Measured on BatchWriteItem by the
// ExtendDB suite, tests/python/test_batch.py.
type Shape struct {
	// Positional: an array of nulls in its place, no longer than the
	// structure has members, is a structure without members.
	Positional bool
	// Required is the member (its JSON name) without which the body goes to
	// the older reader.
	Required string
}

var shapes sync.Map // reflect.Type -> Shape

// RegisterShape records the Shape of struct type t. Call it from an init
// function, before serving.
func RegisterShape(t reflect.Type, s Shape) { shapes.Store(t, s) }

func shapeOf(t reflect.Type) Shape {
	s, _ := shapes.Load(t)
	shape, _ := s.(Shape)
	return shape
}

func positional(t reflect.Type) bool { return shapeOf(t).Positional }
