package backoff

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestBackoff_NextDelay(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		minBackoff     time.Duration
		maxBackoff     time.Duration
		expectedRanges [][]time.Duration
	}{
		"exponential backoff with jitter honoring min and max": {
			minBackoff: 100 * time.Millisecond,
			maxBackoff: 10 * time.Second,
			expectedRanges: [][]time.Duration{
				{100 * time.Millisecond, 200 * time.Millisecond},
				{200 * time.Millisecond, 400 * time.Millisecond},
				{400 * time.Millisecond, 800 * time.Millisecond},
				{800 * time.Millisecond, 1600 * time.Millisecond},
				{1600 * time.Millisecond, 3200 * time.Millisecond},
				{3200 * time.Millisecond, 6400 * time.Millisecond},
				{6400 * time.Millisecond, 10000 * time.Millisecond},
				{6400 * time.Millisecond, 10000 * time.Millisecond},
			},
		},
		"exponential backoff with max equal to the end of a range": {
			minBackoff: 100 * time.Millisecond,
			maxBackoff: 800 * time.Millisecond,
			expectedRanges: [][]time.Duration{
				{100 * time.Millisecond, 200 * time.Millisecond},
				{200 * time.Millisecond, 400 * time.Millisecond},
				{400 * time.Millisecond, 800 * time.Millisecond},
				{400 * time.Millisecond, 800 * time.Millisecond},
			},
		},
		"exponential backoff with max equal to the end of a range + 1": {
			minBackoff: 100 * time.Millisecond,
			maxBackoff: 801 * time.Millisecond,
			expectedRanges: [][]time.Duration{
				{100 * time.Millisecond, 200 * time.Millisecond},
				{200 * time.Millisecond, 400 * time.Millisecond},
				{400 * time.Millisecond, 800 * time.Millisecond},
				{800 * time.Millisecond, 801 * time.Millisecond},
				{800 * time.Millisecond, 801 * time.Millisecond},
			},
		},
		"exponential backoff with max equal to the end of a range - 1": {
			minBackoff: 100 * time.Millisecond,
			maxBackoff: 799 * time.Millisecond,
			expectedRanges: [][]time.Duration{
				{100 * time.Millisecond, 200 * time.Millisecond},
				{200 * time.Millisecond, 400 * time.Millisecond},
				{400 * time.Millisecond, 799 * time.Millisecond},
				{400 * time.Millisecond, 799 * time.Millisecond},
			},
		},
		"min backoff is equal to max": {
			minBackoff: 100 * time.Millisecond,
			maxBackoff: 100 * time.Millisecond,
			expectedRanges: [][]time.Duration{
				{100 * time.Millisecond, 100 * time.Millisecond},
				{100 * time.Millisecond, 100 * time.Millisecond},
				{100 * time.Millisecond, 100 * time.Millisecond},
			},
		},
		"min backoff is greater then max": {
			minBackoff: 200 * time.Millisecond,
			maxBackoff: 100 * time.Millisecond,
			expectedRanges: [][]time.Duration{
				{200 * time.Millisecond, 200 * time.Millisecond},
				{200 * time.Millisecond, 200 * time.Millisecond},
				{200 * time.Millisecond, 200 * time.Millisecond},
			},
		},
	}

	for testName, testData := range tests {
		testData := testData

		t.Run(testName, func(t *testing.T) {
			t.Parallel()

			b := New(context.Background(), Config{
				MinBackoff: testData.minBackoff,
				MaxBackoff: testData.maxBackoff,
				MaxRetries: len(testData.expectedRanges),
			})

			for _, expectedRange := range testData.expectedRanges {
				delay := b.NextDelay()

				if delay < expectedRange[0] || delay > expectedRange[1] {
					t.Errorf("%d expected to be within %d and %d", delay, expectedRange[0], expectedRange[1])
				}
			}
		})
	}
}

func TestBackoff_ErrAndErrCause(t *testing.T) {
	cause := errors.New("my cause")

	tests := map[string]struct {
		ctx              func(*testing.T) context.Context
		expectedErr      error
		expectedErrCause error
	}{
		"context deadline exceeded without cause": {
			ctx: func(t *testing.T) context.Context {
				ctx, cancel := context.WithDeadline(context.Background(), time.Now())
				t.Cleanup(cancel)

				return ctx
			},
			expectedErr:      context.DeadlineExceeded,
			expectedErrCause: context.DeadlineExceeded,
		},
		"context deadline exceeded with cause": {
			ctx: func(t *testing.T) context.Context {
				ctx, cancel := context.WithDeadlineCause(context.Background(), time.Now(), cause)
				t.Cleanup(cancel)

				return ctx
			},
			expectedErr:      context.DeadlineExceeded,
			expectedErrCause: cause,
		},
		"context is canceled without cause": {
			ctx: func(_ *testing.T) context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return ctx
			},
			expectedErr:      context.Canceled,
			expectedErrCause: context.Canceled,
		},
		"context is canceled with cause": {
			ctx: func(_ *testing.T) context.Context {
				ctx, cancel := context.WithCancelCause(context.Background())
				cancel(cause)

				return ctx
			},
			expectedErr:      context.Canceled,
			expectedErrCause: cause,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			b := New(testData.ctx(t), Config{})

			// Wait until the backoff returns error.
			require.Eventually(t, func() bool {
				return b.Err() != nil
			}, time.Second, 10*time.Millisecond)

			require.Equal(t, testData.expectedErr, b.Err())
			require.Equal(t, testData.expectedErrCause, b.ErrCause())
		})
	}
}

func TestBackoff_MaxRetriesCountsRetries(t *testing.T) {
	for _, maxRetries := range []int{1, 3} {
		b := New(context.Background(), Config{MaxRetries: maxRetries})
		attempts := 0
		for b.Ongoing() {
			attempts++
			require.NoError(t, b.Err())
			b.Wait()
			require.LessOrEqual(t, attempts, maxRetries+1)
		}
		require.Equal(t, maxRetries+1, attempts)
		require.Equal(t, maxRetries, b.NumRetries())
		require.EqualError(t, b.Err(), fmt.Sprintf("terminated after %d retries", maxRetries))
		b.Reset()
		require.True(t, b.Ongoing())
		require.Zero(t, b.NumRetries())
		require.NoError(t, b.Err())
	}
}

func TestBackoff_NextDelayRespectsRetryLimit(t *testing.T) {
	b := New(context.Background(), Config{MinBackoff: time.Second, MaxBackoff: time.Second, MaxRetries: 1})
	require.Equal(t, time.Second, b.NextDelay())
	require.True(t, b.Ongoing(), "the first retry should be allowed")
	require.NoError(t, b.Err())
	require.Zero(t, b.NextDelay(), "the failed final attempt should not request another delay")
	require.False(t, b.Ongoing())
	require.Equal(t, 1, b.NumRetries())
}

func TestBackoff_UnlimitedRetriesAndCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := New(ctx, Config{})
	for i := 0; i < 20; i++ {
		require.True(t, b.Ongoing())
		b.Wait()
	}
	require.Equal(t, 20, b.NumRetries())
	require.NoError(t, b.Err())
	cancel()
	require.False(t, b.Ongoing())
	require.ErrorIs(t, b.Err(), context.Canceled)
}

func TestBackoff_WaitDoesNotSleepAfterFinalAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := New(context.Background(), Config{
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			MaxRetries: 1,
		})
		start := time.Now()
		attempts := 0
		for b.Ongoing() {
			attempts++
			b.Wait()
		}
		require.Equal(t, 2, attempts)
		require.Equal(t, time.Millisecond, time.Since(start))
	})
}
