package regex

import "sync/atomic"

// goFallbackAllowed is set by embedders that build without cgo and accept Go regexp
// semantics. It has no effect when ICU is compiled in.
var goFallbackAllowed atomic.Bool

// AllowGoFallback opts in to the Go standard library regex engine when ICU is not
// compiled in. See sqle.AllowGoRegexWithoutCgo.
func AllowGoFallback() { goFallbackAllowed.Store(true) }

// UsingICU reports whether the MySQL-compatible ICU engine is compiled in.
func UsingICU() bool { return icuCompiledIn }
