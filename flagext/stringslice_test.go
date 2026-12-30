package flagext

import (
	"flag"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStringSlice(t *testing.T) {
	var s StringSlice
	assert.Equal(t, "[]", s.String())

	require.NoError(t, s.Set("a"))
	require.NoError(t, s.Set("b"))
	assert.Equal(t, []string{"a", "b"}, []string(s))
	assert.Equal(t, "[a b]", s.String())
}

func TestStringSliceFlag(t *testing.T) {
	var s StringSlice
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.Var(&s, "item", "an item")

	require.NoError(t, fs.Parse([]string{"-item=a", "-item=b"}))
	assert.Equal(t, []string{"a", "b"}, []string(s))
}
