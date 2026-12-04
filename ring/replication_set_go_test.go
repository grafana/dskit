package ring

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/grafana/dskit/concurrency"
)

func TestDoUntilQuorum_CustomGo(t *testing.T) {
	// A pool smaller than the number of instances also exercises the pool's fallback to spawning goroutines.
	pool := concurrency.NewReusableGoroutinesPool(1)
	defer pool.Close()

	calls := atomic.NewInt64(0)
	cfg := DoUntilQuorumConfig{
		Go: func(f func()) {
			calls.Inc()
			pool.Go(f)
		},
	}

	r := ReplicationSet{
		Instances: []InstanceDesc{{Addr: "instance-1"}, {Addr: "instance-2"}, {Addr: "instance-3"}},
		MaxErrors: 1,
	}

	results, err := DoUntilQuorum(context.Background(), r, cfg, func(_ context.Context, desc *InstanceDesc) (string, error) {
		return desc.Addr, nil
	}, func(string) {})
	require.NoError(t, err)
	require.Len(t, results, 2)
	require.Equal(t, int64(3), calls.Load())
}

func TestDoMultiUntilQuorumWithoutSuccessfulContextCancellation_CustomGo(t *testing.T) {
	pool := concurrency.NewReusableGoroutinesPool(2)
	defer pool.Close()

	calls := atomic.NewInt64(0)
	cfg := DoUntilQuorumConfig{
		Go: func(f func()) {
			calls.Inc()
			pool.Go(f)
		},
	}

	sets := []ReplicationSet{
		{Instances: []InstanceDesc{{Addr: "instance-1"}, {Addr: "instance-2"}}},
		{Instances: []InstanceDesc{{Addr: "instance-3"}}},
	}

	results, err := DoMultiUntilQuorumWithoutSuccessfulContextCancellation(context.Background(), sets, cfg, func(_ context.Context, desc *InstanceDesc, cancel context.CancelCauseFunc) (string, error) {
		cancel(nil)
		return desc.Addr, nil
	}, func(string) {})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"instance-1", "instance-2", "instance-3"}, results)
	// One per replication set, plus one per instance.
	require.Equal(t, int64(5), calls.Load())
}

// deepGoroutineStack forces a freshly started goroutine to grow its stack several times, mimicking deep call chains
// such as gRPC client stream creation through interceptors and tracing.
//
//go:noinline
func deepGoroutineStack(depth int) int {
	var buf [128]byte
	buf[depth%len(buf)] = byte(depth)
	if depth == 0 {
		return int(buf[0])
	}
	return deepGoroutineStack(depth-1) + int(buf[depth%len(buf)])
}

func BenchmarkDoUntilQuorum_DeepStack(b *testing.B) {
	instances := make([]InstanceDesc, 0, 9)
	for zone := 0; zone < 3; zone++ {
		for i := 0; i < 3; i++ {
			instances = append(instances, InstanceDesc{Addr: fmt.Sprintf("zone-%d-instance-%d", zone, i), Zone: fmt.Sprintf("zone-%d", zone)})
		}
	}
	r := ReplicationSet{Instances: instances, MaxUnavailableZones: 1}

	f := func(_ context.Context, _ *InstanceDesc) (int, error) {
		return deepGoroutineStack(200), nil
	}

	pool := concurrency.NewReusableGoroutinesPool(100)
	defer pool.Close()

	for _, tc := range []struct {
		name string
		cfg  DoUntilQuorumConfig
	}{
		{name: "go statement", cfg: DoUntilQuorumConfig{}},
		{name: "reusable goroutines pool", cfg: DoUntilQuorumConfig{Go: pool.Go}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := DoUntilQuorum(context.Background(), r, tc.cfg, f, func(int) {}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
