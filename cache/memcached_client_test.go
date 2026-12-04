package cache

import (
	"context"
	"flag"
	"fmt"
	"hash/crc32"
	"net"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/gomemcache/memcache"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
)

func TestMemcachedClient_SetAsync(t *testing.T) {
	t.Run("with non-zero TTL", func(t *testing.T) {
		client, _, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)
		client.SetAsync("foo", []byte("bar"), 10*time.Second)
		require.NoError(t, client.wait())

		ctx := context.Background()
		res := client.GetMulti(ctx, []string{"foo"})
		require.Equal(t, map[string][]byte{"foo": []byte("bar")}, res)
	})

	t.Run("with truncated zero TTL", func(t *testing.T) {
		client, _, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)
		client.SetAsync("foo", []byte("bar"), 100*time.Millisecond)
		require.NoError(t, client.wait())

		ctx := context.Background()
		res := client.GetMulti(ctx, []string{"foo"})
		require.Empty(t, res)
	})

	t.Run("with zero TTL", func(t *testing.T) {
		client, _, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)
		client.SetAsync("foo", []byte("bar"), 0)
		require.NoError(t, client.wait())

		ctx := context.Background()
		res := client.GetMulti(ctx, []string{"foo"})
		require.Equal(t, map[string][]byte{"foo": []byte("bar")}, res)
	})
}

func TestMemcachedClient_SetAsync_Batching(t *testing.T) {
	cfg := MemcachedClientConfig{
		Addresses:                     []string{"localhost"},
		AsyncBufferBatchEnabled:       true,
		MaxAsyncBufferSize:            128,
		MaxAsyncConcurrency:           1,
		MaxAsyncBufferServerBatchSize: 64,
		MaxAsyncBufferBatchAge:        time.Second,
		MaxAsyncBufferBatchItems:      1024,
		MaxAsyncBufferBatchSize:       16 * 1024 * 1024,
	}

	// Run the following tests with synctest because we can't use
	// the client.wait() method to ensure entries in the async queue
	// are flushed by the time we assert their results. Instead, just
	// wait long enough to make sure a batch has been flushed.

	t.Run("with non-zero TTL", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, _, err := setupMemcachedClient(t, cfg)
			require.NoError(t, err)

			client.SetAsync("foo", []byte("bar"), 300*time.Second)
			time.Sleep(10 * cfg.MaxAsyncBufferBatchAge)

			ctx := context.Background()
			res := client.GetMulti(ctx, []string{"foo"})
			require.Equal(t, map[string][]byte{"foo": []byte("bar")}, res)
		})
	})

	t.Run("with truncated zero TTL", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, _, err := setupMemcachedClient(t, cfg)
			require.NoError(t, err)

			client.SetAsync("foo", []byte("bar"), 500*time.Millisecond)
			time.Sleep(10 * cfg.MaxAsyncBufferBatchAge)

			ctx := context.Background()
			res := client.GetMulti(ctx, []string{"foo"})
			require.Empty(t, res)
		})
	})

	t.Run("with zero TTL", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, _, err := setupMemcachedClient(t, cfg)
			require.NoError(t, err)

			client.SetAsync("foo", []byte("bar"), time.Duration(0))
			time.Sleep(10 * cfg.MaxAsyncBufferBatchAge)

			ctx := context.Background()
			res := client.GetMulti(ctx, []string{"foo"})
			require.Equal(t, map[string][]byte{"foo": []byte("bar")}, res)
		})
	})

	t.Run("with invalid key", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, _, err := setupMemcachedClient(t, cfg)
			require.NoError(t, err)

			client.SetAsync("foo bar", []byte("bar"), 300*time.Second)
			time.Sleep(10 * cfg.MaxAsyncBufferBatchAge)

			ctx := context.Background()
			res := client.GetMulti(ctx, []string{"foo bar"})
			require.Empty(t, res)

			skipped := testutil.ToFloat64(client.metrics.skipped.WithLabelValues(opSetMulti, reasonMalformedKey))
			require.Equal(t, float64(1), skipped)
		})
	})

	t.Run("with invalid shard key", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, _, err := setupMemcachedClient(t, cfg)
			require.NoError(t, err)

			client.SetAsync("foo", []byte("bar"), 300*time.Second, WithShardKey("invalid shard"))
			time.Sleep(10 * cfg.MaxAsyncBufferBatchAge)

			ctx := context.Background()
			res := client.GetMulti(ctx, []string{"foo"}, WithShardKey("invalid shard"))
			require.Empty(t, res)

			skipped := testutil.ToFloat64(client.metrics.skipped.WithLabelValues(opSetMulti, reasonMalformedKey))
			require.Equal(t, float64(1), skipped)
		})
	})
}

func TestMemcachedClient_Set(t *testing.T) {
	t.Run("with non-zero TTL", func(t *testing.T) {
		ctx := context.Background()
		client, _, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)
		require.NoError(t, client.Set(ctx, "foo", []byte("bar"), time.Minute))

		res := client.GetMulti(ctx, []string{"foo"})
		require.Equal(t, map[string][]byte{"foo": []byte("bar")}, res)
	})

	t.Run("with truncated TTL", func(t *testing.T) {
		ctx := context.Background()
		client, _, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)
		err = client.Set(ctx, "foo", []byte("bar"), 100*time.Millisecond)
		require.ErrorIs(t, err, ErrInvalidTTL)
	})

	t.Run("with zero TTL", func(t *testing.T) {
		ctx := context.Background()
		client, _, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)
		require.NoError(t, client.Set(ctx, "foo", []byte("bar"), 0))

		res := client.GetMulti(ctx, []string{"foo"})
		require.Equal(t, map[string][]byte{"foo": []byte("bar")}, res)
	})
}

func TestMemcachedClient_Add(t *testing.T) {
	t.Run("item does not exist", func(t *testing.T) {
		ctx := context.Background()
		client, _, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)
		require.NoError(t, client.Add(ctx, "foo", []byte("bar"), time.Minute))
	})

	t.Run("item already exists", func(t *testing.T) {
		ctx := context.Background()
		client, mock, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)

		require.NoError(t, mock.Set(&memcache.Item{
			Key:        "foo",
			Value:      []byte("baz"),
			Expiration: 60,
		}))

		err = client.Add(ctx, "foo", []byte("bar"), time.Minute)
		require.ErrorIs(t, err, ErrNotStored)
	})
}

func TestMemcachedClient_GetMulti(t *testing.T) {
	t.Run("no allocator", func(t *testing.T) {
		client, backend, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)
		require.NoError(t, client.Set(t.Context(), "foo", []byte("bar"), 10*time.Second))

		ctx := context.Background()
		res := client.GetMulti(ctx, []string{"foo"})
		require.Equal(t, map[string][]byte{"foo": []byte("bar")}, res)
		require.Equal(t, 0, backend.allocations)
	})

	t.Run("with allocator", func(t *testing.T) {
		client, backend, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)
		require.NoError(t, client.Set(t.Context(), "foo", []byte("bar"), 10*time.Second))

		res := client.GetMulti(context.Background(), []string{"foo"}, WithAllocator(&nopAllocator{}))
		require.Equal(t, map[string][]byte{"foo": []byte("bar")}, res)
		require.Equal(t, 1, backend.allocations)
	})

	t.Run("multiple batches", func(t *testing.T) {
		client, backend, err := setupDefaultMemcachedClient(t)
		client.config.MaxGetMultiBatchSize = 2

		require.NoError(t, err)
		client.SetMultiAsync(map[string][]byte{
			"foo1": []byte("bar1"),
			"foo2": []byte("bar2"),
			"foo3": []byte("bar3"),
			"foo4": []byte("bar4"),
			"foo5": []byte("bar5"),
		}, 10*time.Second)
		require.NoError(t, client.wait())

		ctx := context.Background()
		res := client.GetMulti(ctx, []string{"foo1", "foo2", "foo3", "foo4", "foo5"})
		require.Equal(t, map[string][]byte{
			"foo1": []byte("bar1"),
			"foo2": []byte("bar2"),
			"foo3": []byte("bar3"),
			"foo4": []byte("bar4"),
			"foo5": []byte("bar5"),
		}, res)
		require.Equal(t, 0, backend.allocations)
	})
}

func TestMemcachedClient_GetMultiWithError(t *testing.T) {
	t.Run("returns error from backend", func(t *testing.T) {
		backendErr := fmt.Errorf("connection failed")
		backend := &erroringMockMemcachedClientBackend{
			mockMemcachedClientBackend: newMockMemcachedClientBackend(),
			err:                        backendErr,
		}
		client, err := newMemcachedClient(
			log.NewNopLogger(),
			backend,
			&mockServerSelector{
				servers: []mockServer{
					{addr: "127.0.0.1:11211"},
				},
			},
			MemcachedClientConfig{
				Addresses:           []string{"localhost"},
				MaxAsyncConcurrency: 1,
				MaxAsyncBufferSize:  10,
			},
			prometheus.NewPedanticRegistry(),
			"test",
		)
		require.NoError(t, err)

		ctx := context.Background()
		res, err := client.GetMultiWithError(ctx, []string{"foo"})
		require.ErrorIs(t, err, backendErr)
		require.Empty(t, res)
	})

	t.Run("returns partial results with error", func(t *testing.T) {
		backendErr := fmt.Errorf("connection failed")
		backend := &selectiveErrorMockMemcachedClientBackend{
			mockMemcachedClientBackend: newMockMemcachedClientBackend(),
			failOnCalls:                map[int]error{2: backendErr}, // Fail on 2nd batch
		}

		client, err := newMemcachedClient(
			log.NewNopLogger(),
			backend,
			&mockServerSelector{
				servers: []mockServer{
					{addr: "127.0.0.1:11211"},
				},
			},
			MemcachedClientConfig{
				Addresses:            []string{"localhost"},
				MaxAsyncConcurrency:  1,
				MaxAsyncBufferSize:   10,
				MaxGetMultiBatchSize: 1, // Force each key into its own batch
			},
			prometheus.NewPedanticRegistry(),
			"test",
		)
		require.NoError(t, err)

		// Set up 3 keys
		backend.values["foo"] = &memcache.Item{Key: "foo", Value: []byte("bar")}
		backend.values["baz"] = &memcache.Item{Key: "baz", Value: []byte("qux")}
		backend.values["abc"] = &memcache.Item{Key: "abc", Value: []byte("def")}

		ctx := context.Background()
		res, err := client.GetMultiWithError(ctx, []string{"foo", "baz", "abc"})

		// Should have error from the failed batch
		require.ErrorIs(t, err, backendErr)
		// Should have partial results from successful batches (2 out of 3)
		require.Len(t, res, 2)
	})
}

func TestMemcachedClient_Increment(t *testing.T) {
	client, _, err := setupDefaultMemcachedClient(t)
	require.NoError(t, err)

	key := "foo"
	initialValue := []byte("2")

	require.NoError(t, client.Set(t.Context(), key, initialValue, 10*time.Second))

	incrementedValue, err := client.Increment(context.Background(), key, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(3), incrementedValue)
}

func TestMemcachedClient_Decrement(t *testing.T) {
	client, _, err := setupDefaultMemcachedClient(t)
	require.NoError(t, err)

	key := "foo"
	initialValue := []byte("2")

	require.NoError(t, client.Set(t.Context(), key, initialValue, 10*time.Second))

	incrementedValue, err := client.Decrement(context.Background(), key, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(1), incrementedValue)
}

func TestMemcachedClient_ClientInfoMetric(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	_, err := newMemcachedClient(
		log.NewNopLogger(),
		newMockMemcachedClientBackend(),
		&mockServerSelector{},
		MemcachedClientConfig{
			Addresses:                            []string{"localhost"},
			MaxAsyncConcurrency:                  1,
			MaxAsyncBufferSize:                   10,
			MinIdleConnectionsHeadroomPercentage: 12.5,
		},
		reg,
		"test",
	)
	require.NoError(t, err)

	families, err := reg.Gather()
	require.NoError(t, err)

	var found bool
	for _, mf := range families {
		if mf.GetName() != "cache_client_info" {
			continue
		}
		found = true
		require.Len(t, mf.GetMetric(), 1)
		for _, l := range mf.GetMetric()[0].GetLabel() {
			if l.GetName() == "min_idle_connections_headroom_percentage" {
				require.Equal(t, "12.50", l.GetValue())
				return
			}
		}
		require.Fail(t, "label min_idle_connections_headroom_percentage not found")
	}
	require.True(t, found, "cache_client_info metric not found")
}

func TestMemcachedClient_Touch(t *testing.T) {
	client, backend, err := setupDefaultMemcachedClient(t)
	require.NoError(t, err)

	key := "foo"
	value := []byte("bar")
	expiration := 10 * time.Second

	require.NoError(t, client.Set(t.Context(), key, value, expiration))

	newExpiration := 20 * time.Second
	err = client.Touch(context.Background(), key, newExpiration)
	require.NoError(t, err)
	require.Equal(t, int32(newExpiration.Seconds()), backend.values[key].Expiration)
}

func TestMemcachedClient_GetMultiWithCAS(t *testing.T) {
	t.Run("returns values with their tokens", func(t *testing.T) {
		ctx := context.Background()
		client, _, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)
		require.NoError(t, client.Set(ctx, "foo", []byte("bar"), time.Minute))
		require.NoError(t, client.Set(ctx, "baz", []byte("qux"), time.Minute))

		res, err := client.GetMultiWithCAS(ctx, []string{"foo", "baz", "missing"})
		require.NoError(t, err)
		require.Len(t, res, 2)
		require.Equal(t, []byte("bar"), res["foo"].Value)
		require.Equal(t, []byte("qux"), res["baz"].Value)
		require.NotZero(t, res["foo"].CasID)
		require.NotEqual(t, res["foo"].CasID, res["baz"].CasID)

		// Every store assigns a new token.
		require.NoError(t, client.Set(ctx, "foo", []byte("bar"), time.Minute))
		again, err := client.GetMultiWithCAS(ctx, []string{"foo"})
		require.NoError(t, err)
		require.NotEqual(t, res["foo"].CasID, again["foo"].CasID)
	})

	t.Run("returns error from backend", func(t *testing.T) {
		backendErr := fmt.Errorf("connection failed")
		backend := &erroringMockMemcachedClientBackend{
			mockMemcachedClientBackend: newMockMemcachedClientBackend(),
			err:                        backendErr,
		}
		client, err := newMemcachedClient(
			log.NewNopLogger(),
			backend,
			&mockServerSelector{
				servers: []mockServer{
					{addr: "127.0.0.1:11211"},
				},
			},
			MemcachedClientConfig{
				Addresses:           []string{"localhost"},
				MaxAsyncConcurrency: 1,
				MaxAsyncBufferSize:  10,
			},
			prometheus.NewPedanticRegistry(),
			"test",
		)
		require.NoError(t, err)

		res, err := client.GetMultiWithCAS(context.Background(), []string{"foo"})
		require.ErrorIs(t, err, backendErr)
		require.Empty(t, res)
	})
}

func TestMemcachedClient_CompareAndSwap(t *testing.T) {
	// setup stores "foo" and returns the token of that version.
	setup := func(t *testing.T) (*MemcachedClient, *mockMemcachedClientBackend, uint64) {
		ctx := context.Background()
		client, backend, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)
		require.NoError(t, client.Set(ctx, "foo", []byte("bar"), 10*time.Second))

		res, err := client.GetMultiWithCAS(ctx, []string{"foo"})
		require.NoError(t, err)
		return client, backend, res["foo"].CasID
	}

	t.Run("stores while the item is unchanged", func(t *testing.T) {
		client, backend, casID := setup(t)

		err := client.CompareAndSwap(context.Background(), "foo", []byte("baz"), 20*time.Second, casID)
		require.NoError(t, err)
		require.Equal(t, []byte("baz"), backend.values["foo"].Value)
		require.Equal(t, int32(20), backend.values["foo"].Expiration)
	})

	t.Run("conflicts when the item changed since the read", func(t *testing.T) {
		ctx := context.Background()
		client, backend, casID := setup(t)
		require.NoError(t, client.Set(ctx, "foo", []byte("other"), 10*time.Second))

		err := client.CompareAndSwap(ctx, "foo", []byte("baz"), 20*time.Second, casID)
		require.ErrorIs(t, err, ErrCASConflict)
		require.Equal(t, []byte("other"), backend.values["foo"].Value)
	})

	t.Run("conflicts after its own store", func(t *testing.T) {
		ctx := context.Background()
		client, _, casID := setup(t)
		require.NoError(t, client.CompareAndSwap(ctx, "foo", []byte("baz"), 20*time.Second, casID))

		err := client.CompareAndSwap(ctx, "foo", []byte("qux"), 20*time.Second, casID)
		require.ErrorIs(t, err, ErrCASConflict)
	})

	t.Run("misses when the item is gone", func(t *testing.T) {
		ctx := context.Background()
		client, _, casID := setup(t)
		require.NoError(t, client.Delete(ctx, "foo"))

		err := client.CompareAndSwap(ctx, "foo", []byte("baz"), 20*time.Second, casID)
		require.ErrorIs(t, err, memcache.ErrCacheMiss)
	})

	t.Run("with truncated TTL", func(t *testing.T) {
		client, _, casID := setup(t)

		err := client.CompareAndSwap(context.Background(), "foo", []byte("baz"), 100*time.Millisecond, casID)
		require.ErrorIs(t, err, ErrInvalidTTL)
	})

	t.Run("rejects an item over the max size instead of skipping it", func(t *testing.T) {
		ctx := context.Background()
		backend := newMockMemcachedClientBackend()
		client, err := newMemcachedClient(
			log.NewNopLogger(),
			backend,
			&mockServerSelector{
				servers: []mockServer{
					{addr: "127.0.0.1:11211"},
				},
			},
			MemcachedClientConfig{
				Addresses:           []string{"localhost"},
				MaxAsyncConcurrency: 1,
				MaxAsyncBufferSize:  10,
				MaxItemSize:         3,
			},
			prometheus.NewPedanticRegistry(),
			"test",
		)
		require.NoError(t, err)
		require.NoError(t, client.Set(ctx, "foo", []byte("bar"), 10*time.Second))
		res, err := client.GetMultiWithCAS(ctx, []string{"foo"})
		require.NoError(t, err)

		// Set skips an oversized item and reports success; a conditional store must not.
		err = client.CompareAndSwap(ctx, "foo", []byte("too big"), 20*time.Second, res["foo"].CasID)
		require.ErrorIs(t, err, ErrItemTooLarge)
		require.Equal(t, []byte("bar"), backend.values["foo"].Value)
		err = client.CompareAndSwap(ctx, "missing", []byte("too big"), 20*time.Second, 42)
		require.ErrorIs(t, err, ErrItemTooLarge)
	})
}

func TestMemcachedClient_FlushAll(t *testing.T) {
	client, _, err := setupDefaultMemcachedClient(t)
	require.NoError(t, err)

	keys := []string{"foo", "bar"}
	expiration := 10 * time.Second

	client.SetMultiAsync(map[string][]byte{"foo": []byte("bar"), "bar": []byte("baz")}, expiration)
	require.NoError(t, client.wait())

	// Verify that the data is initially present
	tmpRes := client.GetMulti(context.Background(), keys)
	require.NotEmpty(t, tmpRes)

	// FlushAll operation
	err = client.FlushAll(context.Background())
	require.NoError(t, err)

	// Verify that the cash is empty after FlushAll
	res := client.GetMulti(context.Background(), keys)
	require.Empty(t, res)
}

func TestMemcachedClient_Delete(t *testing.T) {
	client, _, err := setupDefaultMemcachedClient(t)
	require.NoError(t, err)

	key := "foo"
	value := []byte("bar")
	expiration := 10 * time.Second

	require.NoError(t, client.Set(t.Context(), key, value, expiration))

	// Verify that the key is initially present
	initialResult := client.GetMulti(context.Background(), []string{key})
	require.Equal(t, map[string][]byte{key: value}, initialResult)

	// Delete operation
	err = client.Delete(context.Background(), key)
	require.NoError(t, err)

	// Verify that the key is no longer present after deletion
	afterDeletionResult := client.GetMulti(context.Background(), []string{key})
	require.Empty(t, afterDeletionResult)
}

func TestMemcachedClient_Name(t *testing.T) {
	client, _, err := setupDefaultMemcachedClient(t)
	require.NoError(t, err)
	require.Equal(t, "test", client.Name())
}

func TestMemcachedClient_WithShardKey(t *testing.T) {
	ctx := context.Background()
	withShardKey := WithShardKey("object-a")

	t.Run("every method passes the shard key to the backend", func(t *testing.T) {
		tests := map[string]struct {
			method string
			calls  int
			call   func(t *testing.T, c *MemcachedClient)
		}{
			"Set passes the shard key": {
				method: "Set", calls: 1,
				call: func(t *testing.T, c *MemcachedClient) {
					require.NoError(t, c.Set(ctx, "foo", []byte("1"), time.Minute, withShardKey))
				},
			},
			"SetAsync passes the shard key": {
				method: "Set", calls: 1,
				call: func(_ *testing.T, c *MemcachedClient) {
					c.SetAsync("foo", []byte("1"), time.Minute, withShardKey)
				},
			},
			"SetMultiAsync passes the shard key for every key": {
				method: "Set", calls: 2,
				call: func(_ *testing.T, c *MemcachedClient) {
					c.SetMultiAsync(map[string][]byte{"foo": []byte("1"), "bar": []byte("2")}, time.Minute, withShardKey)
				},
			},
			"Add passes the shard key": {
				method: "Add", calls: 1,
				call: func(t *testing.T, c *MemcachedClient) {
					require.NoError(t, c.Add(ctx, "new", []byte("1"), time.Minute, withShardKey))
				},
			},
			"Delete passes the shard key": {
				method: "Delete", calls: 1,
				call: func(t *testing.T, c *MemcachedClient) {
					require.NoError(t, c.Delete(ctx, "foo", withShardKey))
				},
			},
			"Touch passes the shard key": {
				method: "Touch", calls: 1,
				call: func(t *testing.T, c *MemcachedClient) {
					require.NoError(t, c.Touch(ctx, "foo", time.Minute, withShardKey))
				},
			},
			"Increment passes the shard key": {
				method: "Increment", calls: 1,
				call: func(t *testing.T, c *MemcachedClient) {
					_, err := c.Increment(ctx, "foo", 1, withShardKey)
					require.NoError(t, err)
				},
			},
			"Decrement passes the shard key": {
				method: "Decrement", calls: 1,
				call: func(t *testing.T, c *MemcachedClient) {
					_, err := c.Decrement(ctx, "foo", 1, withShardKey)
					require.NoError(t, err)
				},
			},
			"CompareAndSwap passes the shard key": {
				method: "CompareAndSwap", calls: 1,
				call: func(t *testing.T, c *MemcachedClient) {
					res, err := c.GetMultiWithCAS(ctx, []string{"foo"}, withShardKey)
					require.NoError(t, err)
					require.NoError(t, c.CompareAndSwap(ctx, "foo", []byte("2"), time.Minute, res["foo"].CasID, withShardKey))
				},
			},
			"GetMulti passes the shard key": {
				method: "GetMulti", calls: 1,
				call: func(t *testing.T, c *MemcachedClient) {
					require.Equal(t, map[string][]byte{"foo": []byte("1")}, c.GetMulti(ctx, []string{"foo"}, withShardKey))
				},
			},
			"GetMultiWithError passes the shard key": {
				method: "GetMulti", calls: 1,
				call: func(t *testing.T, c *MemcachedClient) {
					res, err := c.GetMultiWithError(ctx, []string{"foo"}, withShardKey)
					require.NoError(t, err)
					require.Equal(t, map[string][]byte{"foo": []byte("1")}, res)
				},
			},
			"GetMultiWithCAS passes the shard key": {
				method: "GetMulti", calls: 1,
				call: func(t *testing.T, c *MemcachedClient) {
					res, err := c.GetMultiWithCAS(ctx, []string{"foo"}, withShardKey)
					require.NoError(t, err)
					require.Equal(t, []byte("1"), res["foo"].Value)
				},
			},
		}

		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				client, backend, err := setupDefaultMemcachedClient(t)
				require.NoError(t, err)
				backend.values["foo"] = &memcache.Item{Key: "foo", Value: []byte("1")}

				tc.call(t, client)
				require.NoError(t, client.wait())

				calls := backend.callsTo(tc.method)
				require.Len(t, calls, tc.calls)
				for _, call := range calls {
					require.Equal(t, "object-a", call.shardKey)
				}
			})
		}
	})

	t.Run("calls without a shard key or with an empty one pass none to the backend", func(t *testing.T) {
		client, backend, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)

		require.NoError(t, client.Set(ctx, "foo", []byte("1"), time.Minute))
		require.NoError(t, client.Set(ctx, "bar", []byte("1"), time.Minute, WithShardKey("")))
		require.Len(t, client.GetMulti(ctx, []string{"foo", "bar"}), 2)
		require.NoError(t, client.Delete(ctx, "foo"))

		require.Len(t, backend.calls, 4)
		for _, call := range backend.calls {
			require.Empty(t, call.shardKey, call.method)
		}
	})

	t.Run("the last shard key option of a call wins", func(t *testing.T) {
		client, backend, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)

		require.NoError(t, client.Set(ctx, "foo", []byte("1"), time.Minute, WithShardKey("object-a"), WithShardKey("object-b")))

		require.Equal(t, []backendCall{{method: "Set", shardKey: "object-b"}}, backend.callsTo("Set"))
	})

	t.Run("GetMulti passes the shard key together with the allocator", func(t *testing.T) {
		client, backend, err := setupDefaultMemcachedClient(t)
		require.NoError(t, err)
		backend.values["foo"] = &memcache.Item{Key: "foo", Value: []byte("1")}

		res := client.GetMulti(ctx, []string{"foo"}, withShardKey, WithAllocator(&nopAllocator{}))

		require.Equal(t, map[string][]byte{"foo": []byte("1")}, res)
		require.Equal(t, 1, backend.allocations)
		require.Equal(t, []backendCall{{method: "GetMulti", shardKey: "object-a"}}, backend.callsTo("GetMulti"))
	})

	t.Run("GetMulti sends every batch with the shard key and picks no server for the keys", func(t *testing.T) {
		keys := []string{"foo1", "foo2", "foo3", "foo4", "foo5"}
		newClient := func() (*MemcachedClient, *mockMemcachedClientBackend, *countingServerSelector) {
			backend := newMockMemcachedClientBackend()
			for _, key := range keys {
				backend.values[key] = &memcache.Item{Key: key, Value: []byte("1")}
			}
			selector := &countingServerSelector{mockServerSelector: &mockServerSelector{
				servers: []mockServer{{addr: "127.0.0.1:11211"}, {addr: "127.0.0.2:11211"}},
			}}
			client, err := newMemcachedClient(
				log.NewNopLogger(),
				backend,
				selector,
				MemcachedClientConfig{
					Addresses:            []string{"localhost"},
					MaxAsyncConcurrency:  1,
					MaxAsyncBufferSize:   10,
					MaxGetMultiBatchSize: 2,
				},
				prometheus.NewPedanticRegistry(),
				"test",
			)
			require.NoError(t, err)
			return client, backend, selector
		}

		client, backend, selector := newClient()
		require.Len(t, client.GetMulti(ctx, keys, withShardKey), len(keys))
		calls := backend.callsTo("GetMulti")
		require.Len(t, calls, 3)
		for _, call := range calls {
			require.Equal(t, "object-a", call.shardKey)
		}
		require.Zero(t, selector.picks.Load())

		// Without the shard key, the client sorts the keys by the server of each key.
		client, _, selector = newClient()
		require.Len(t, client.GetMulti(ctx, keys), len(keys))
		require.Equal(t, int32(len(keys)), selector.picks.Load())
	})
}

func BenchmarkMemcachedClient_sortKeysByServer(b *testing.B) {
	mockSelector := &mockServerSelector{
		servers: []mockServer{
			{addr: "127.0.0.1"},
			{addr: "127.0.0.2"},
			{addr: "127.0.0.3"},
			{addr: "127.0.0.4"},
			{addr: "127.0.0.5"},
			{addr: "127.0.0.6"},
			{addr: "127.0.0.7"},
			{addr: "127.0.0.8"},
		},
	}

	client, err := newMemcachedClient(
		log.NewNopLogger(),
		newMockMemcachedClientBackend(),
		mockSelector,
		MemcachedClientConfig{
			Addresses:           []string{"localhost"},
			MaxAsyncConcurrency: 1,
			MaxAsyncBufferSize:  10,
		},
		prometheus.NewPedanticRegistry(),
		"test",
	)

	if err != nil {
		b.Fatal("unexpected error creating MemcachedClient", err)
	}

	const numKeys = 10_000

	keys := make([]string, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = fmt.Sprintf("some-key:%d", i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		client.sortKeysByServer(keys, "")
	}
}

func setupMemcachedClient(t *testing.T, cfg MemcachedClientConfig) (*MemcachedClient, *mockMemcachedClientBackend, error) {
	backend := newMockMemcachedClientBackend()
	client, err := newMemcachedClient(
		log.NewNopLogger(),
		backend,
		&mockServerSelector{
			servers: []mockServer{
				{
					addr: "127.0.0.1:11211",
				},
				{
					addr: "127.0.0.2:11211",
				},
			},
		},
		cfg,
		prometheus.NewPedanticRegistry(),
		"test",
	)

	if err == nil {
		t.Cleanup(client.Stop)
	}

	return client, backend, err
}

func setupDefaultMemcachedClient(t *testing.T) (*MemcachedClient, *mockMemcachedClientBackend, error) {
	cfg := MemcachedClientConfig{
		Addresses:           []string{"localhost"},
		MaxAsyncConcurrency: 1,
		MaxAsyncBufferSize:  10,
	}

	return setupMemcachedClient(t, cfg)
}

type mockMemcachedClientBackend struct {
	allocations int

	valuesMtx sync.Mutex
	values    map[string]*memcache.Item
	casID     uint64 // the last CAS token handed out; every store gets a new one, as in Memcached

	callsMtx sync.Mutex
	calls    []backendCall
}

// backendCall is a call to the mock backend with the shard key of the call.
type backendCall struct {
	method   string
	shardKey string
}

func newMockMemcachedClientBackend() *mockMemcachedClientBackend {
	return &mockMemcachedClientBackend{
		values: make(map[string]*memcache.Item),
	}
}

// record tracks a call with the shard key that opts set.
func (m *mockMemcachedClientBackend) record(method string, opts []memcache.Option) {
	options := &memcache.Options{}
	for _, opt := range opts {
		opt(options)
	}

	m.callsMtx.Lock()
	defer m.callsMtx.Unlock()
	m.calls = append(m.calls, backendCall{method: method, shardKey: options.ShardKey})
}

// callsTo returns the calls to method in the order they happened.
func (m *mockMemcachedClientBackend) callsTo(method string) []backendCall {
	m.callsMtx.Lock()
	defer m.callsMtx.Unlock()

	var out []backendCall
	for _, call := range m.calls {
		if call.method == method {
			out = append(out, call)
		}
	}
	return out
}

func (m *mockMemcachedClientBackend) GetMulti(ctx context.Context, keys []string, opts ...memcache.Option) (map[string]*memcache.Item, error) {
	m.record("GetMulti", opts)

	options := &memcache.Options{}
	for _, opt := range opts {
		opt(options)
	}

	if options.Alloc != nil {
		m.allocations++
	}

	m.valuesMtx.Lock()
	defer m.valuesMtx.Unlock()

	out := make(map[string]*memcache.Item)
	for _, k := range keys {
		if v, ok := m.values[k]; ok {
			out[k] = v
		}
	}

	return out, nil
}

func (m *mockMemcachedClientBackend) store(item *memcache.Item) {
	m.casID++
	item.CasID = m.casID
	m.values[item.Key] = item
}

func (m *mockMemcachedClientBackend) SetMulti(items []*memcache.Item, batchSize int, opts ...memcache.Option) (memcache.StorageMultiResult, error) {
	m.valuesMtx.Lock()
	defer m.valuesMtx.Unlock()

	m.record("SetMulti", opts)
	for i := range items {
		m.store(items[i])
	}

	return memcache.StorageMultiResult{Stored: len(items)}, nil
}

func (m *mockMemcachedClientBackend) Set(item *memcache.Item, opts ...memcache.Option) error {
	m.valuesMtx.Lock()
	defer m.valuesMtx.Unlock()

	m.record("Set", opts)
	m.store(item)
	return nil
}

func (m *mockMemcachedClientBackend) Add(item *memcache.Item, opts ...memcache.Option) error {
	m.valuesMtx.Lock()
	defer m.valuesMtx.Unlock()

	m.record("Add", opts)
	if _, ok := m.values[item.Key]; ok {
		return memcache.ErrNotStored
	}

	m.store(item)
	return nil
}

func (m *mockMemcachedClientBackend) Delete(key string, opts ...memcache.Option) error {
	m.valuesMtx.Lock()
	defer m.valuesMtx.Unlock()

	m.record("Delete", opts)
	delete(m.values, key)
	return nil
}

func (m *mockMemcachedClientBackend) Touch(key string, seconds int32, opts ...memcache.Option) error {
	m.valuesMtx.Lock()
	defer m.valuesMtx.Unlock()

	m.record("Touch", opts)
	m.values[key].Expiration = seconds
	return nil
}

func (m *mockMemcachedClientBackend) Decrement(key string, delta uint64, opts ...memcache.Option) (uint64, error) {
	m.valuesMtx.Lock()
	defer m.valuesMtx.Unlock()

	m.record("Decrement", opts)
	value, _ := strconv.ParseUint(string(m.values[key].Value), 10, 64)
	value -= delta
	m.values[key].Value = []byte(strconv.FormatUint(value, 10))
	return value, nil
}

func (m *mockMemcachedClientBackend) Increment(key string, delta uint64, opts ...memcache.Option) (uint64, error) {
	m.valuesMtx.Lock()
	defer m.valuesMtx.Unlock()

	m.record("Increment", opts)
	value, _ := strconv.ParseUint(string(m.values[key].Value), 10, 64)
	value += delta
	m.values[key].Value = []byte(strconv.FormatUint(value, 10))
	return value, nil
}

func (m *mockMemcachedClientBackend) CompareAndSwap(item *memcache.Item, opts ...memcache.Option) error {
	m.valuesMtx.Lock()
	defer m.valuesMtx.Unlock()

	m.record("CompareAndSwap", opts)
	current, ok := m.values[item.Key]
	if !ok {
		return memcache.ErrCacheMiss
	}
	if current.CasID != item.CasID {
		return memcache.ErrCASConflict
	}

	m.store(item)
	return nil
}

func (m *mockMemcachedClientBackend) FlushAll() error {
	m.valuesMtx.Lock()
	defer m.valuesMtx.Unlock()

	m.values = make(map[string]*memcache.Item)
	return nil
}

func (m *mockMemcachedClientBackend) Close() {}

// erroringMockMemcachedClientBackend wraps mockMemcachedClientBackend and returns
// a configurable error from GetMulti.
type erroringMockMemcachedClientBackend struct {
	*mockMemcachedClientBackend
	err error
}

func (m *erroringMockMemcachedClientBackend) GetMulti(ctx context.Context, keys []string, opts ...memcache.Option) (map[string]*memcache.Item, error) {
	result, _ := m.mockMemcachedClientBackend.GetMulti(ctx, keys, opts...)
	return result, m.err
}

// selectiveErrorMockMemcachedClientBackend fails GetMulti on specific call numbers.
type selectiveErrorMockMemcachedClientBackend struct {
	*mockMemcachedClientBackend
	failOnCalls map[int]error // map of call number -> error to return
	callCount   int
	mu          sync.Mutex
}

func (m *selectiveErrorMockMemcachedClientBackend) GetMulti(ctx context.Context, keys []string, opts ...memcache.Option) (map[string]*memcache.Item, error) {
	m.mu.Lock()
	m.callCount++
	currentCall := m.callCount
	m.mu.Unlock()

	if err, shouldFail := m.failOnCalls[currentCall]; shouldFail {
		return nil, err
	}
	return m.mockMemcachedClientBackend.GetMulti(ctx, keys, opts...)
}

type mockServer struct {
	addr string
}

func (m mockServer) Network() string {
	return "tcp"
}

func (m mockServer) String() string {
	return m.addr
}

type mockServerSelector struct {
	servers []mockServer
}

func (s *mockServerSelector) PickServer(key string) (net.Addr, error) {
	cs := crc32.ChecksumIEEE([]byte(key))
	return s.servers[cs%uint32(len(s.servers))], nil
}
func (s *mockServerSelector) Each(f func(net.Addr) error) error {
	for _, srv := range s.servers {
		if err := f(srv); err != nil {
			return err
		}
	}

	return nil
}
func (s *mockServerSelector) SetServers(_ ...string) error {
	return nil
}

// countingServerSelector counts the servers that the client picks.
type countingServerSelector struct {
	*mockServerSelector
	picks atomic.Int32
}

func (s *countingServerSelector) PickServer(key string) (net.Addr, error) {
	s.picks.Inc()
	return s.mockServerSelector.PickServer(key)
}

type nopAllocator struct{}

func (n nopAllocator) Get(_ int) *[]byte { return nil }
func (n nopAllocator) Put(_ *[]byte)     {}

func memcachedClientConfigDefaultValues(cfg *MemcachedClientConfig) {
	// Init default values. We can't use flagext.DefaultValues() because MemcachedClientConfig
	// does not implement any of the supported interfaces.
	fs := flag.NewFlagSet("", flag.PanicOnError)
	cfg.RegisterFlagsWithPrefix("", fs)
	_ = fs.Parse([]string{})
}
