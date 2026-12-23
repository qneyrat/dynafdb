// Package version identifies the build. The release build sets Version and
// Commit with -ldflags -X (deploy/Dockerfile).
package version

import "runtime/debug"

var (
	Version = "dev"
	Commit  = ""
)

// String is "<version> (<commit>, <go version>)".
func String() string {
	c, g := Commit, ""
	if bi, ok := debug.ReadBuildInfo(); ok {
		g = bi.GoVersion
		for _, s := range bi.Settings {
			if s.Key == "vcs.revision" && c == "" {
				c = s.Value
			}
		}
	}
	if c == "" {
		c = "unknown commit"
	}
	return Version + " (" + c + ", " + g + ")"
}
