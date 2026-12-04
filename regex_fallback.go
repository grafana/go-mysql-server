// Copyright 2026 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sqle

import "github.com/dolthub/go-mysql-server/internal/regex"

// AllowGoRegexWithoutCgo lets a binary built with CGO_ENABLED=0 and without the
// gms_pure_go tag evaluate REGEXP functions with Go's regexp package. Without this call,
// such a binary compiles but every REGEXP function returns ErrICURegexUnavailable.
//
// This is for embedders that cannot thread a build tag through every build path
// (go test, gopls, linters, code generators, downstream modules). Go's engine is not
// MySQL-compatible: no back-references, no lookaround, different named-group syntax.
// It is a no-op when ICU is compiled in. Call it once, before running queries.
func AllowGoRegexWithoutCgo() { regex.AllowGoFallback() }

// RegexEngineIsICU reports whether REGEXP functions use the MySQL-compatible ICU engine.
func RegexEngineIsICU() bool { return regex.UsingICU() }
