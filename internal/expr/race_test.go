//go:build race

package expr

func init() { raceFactor = 10 }
