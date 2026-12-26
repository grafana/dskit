package flagext

import (
	"flag"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIgnoredFlag(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	IgnoredFlag(fs, "ignored-flag", "this flag is ignored")

	require.NoError(t, fs.Parse([]string{"-ignored-flag=value", "-ignored-flag=other"}))
	assert.Equal(t, "ignored", fs.Lookup("ignored-flag").Value.String())
}
