package flagext

import (
	"bytes"
	"flag"
	"testing"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeprecatedFlag(t *testing.T) {
	var buf bytes.Buffer
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	DeprecatedFlag(fs, "old-flag", "this flag does nothing", log.NewLogfmtLogger(&buf))

	before := testutil.ToFloat64(DeprecatedFlagsUsed)
	require.NoError(t, fs.Parse([]string{"-old-flag=value"}))

	assert.Contains(t, buf.String(), "flag disabled")
	assert.Contains(t, buf.String(), "old-flag")
	assert.Equal(t, before+1, testutil.ToFloat64(DeprecatedFlagsUsed))
	assert.Equal(t, "deprecated", fs.Lookup("old-flag").Value.String())
}
