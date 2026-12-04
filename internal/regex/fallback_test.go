//go:build !cgo && !gms_pure_go

package regex

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGoFallbackRequiresOptIn(t *testing.T) {
	ctx := context.Background()
	require.False(t, UsingICU())

	re := CreateRegex(1024)
	err := re.SetRegexString(ctx, "a+", RegexFlags_None)
	require.True(t, ErrICURegexUnavailable.Is(err), "got %v", err)

	AllowGoFallback()
	re = CreateRegex(1024)
	require.NoError(t, re.SetRegexString(ctx, "a+", RegexFlags_None))
	require.NoError(t, re.SetMatchString(ctx, "baaa"))
	ok, err := re.Matches(ctx, 0, 0)
	require.NoError(t, err)
	require.True(t, ok)
}
