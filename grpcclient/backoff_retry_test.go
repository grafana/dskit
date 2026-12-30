package grpcclient

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/grafana/dskit/backoff"
)

func TestRateLimitRetrierUsesEntireRetryBudget(t *testing.T) {
	for _, tc := range []struct {
		name        string
		lastSuccess bool
	}{
		{name: "success on final retry", lastSuccess: true},
		{name: "retry budget exhausted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const maxRetries = 3
			retrier := NewRateLimitRetrier(backoff.Config{MaxRetries: maxRetries})
			attempts := 0
			invoker := func(_ context.Context, _ string, _, _ interface{}, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				attempts++
				if tc.lastSuccess && attempts == maxRetries+1 {
					return nil
				}
				return status.Error(codes.ResourceExhausted, "rate limited")
			}
			err := retrier(context.Background(), "/test", nil, nil, nil, invoker)
			require.Equal(t, maxRetries+1, attempts)
			if tc.lastSuccess {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "terminated after 3 retries")
				require.ErrorContains(t, err, "rate limited")
			}
		})
	}
}
