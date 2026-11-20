package cache

import (
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grafana/gomemcache/memcache"
	"go.uber.org/atomic"

	"github.com/stretchr/testify/require"
)

func TestAsyncQueue_Run(t *testing.T) {
	q := newAsyncQueue(10, 10)
	defer q.stop()

	var i atomic.Int32
	_ = q.submit(func() { i.Add(1) })
	_ = q.submit(func() { i.Add(-1) })
	_ = q.submit(func() { i.Add(1) })
	_ = q.submit(func() { i.Add(-1) })
	_ = q.submit(func() { i.Add(1) })

	// Wait for all operations to finish.
	time.Sleep(100 * time.Millisecond)

	require.Equal(t, int32(1), i.Load())
}

func TestAsyncQueue_QueueFullError(t *testing.T) {
	const queueLength = 10

	q := newAsyncQueue(queueLength, 1)
	defer q.stop()

	doneCh := make(chan struct{})
	defer func() {
		close(doneCh)
	}()

	// Keep worker busy.
	_ = q.submit(func() {
		<-doneCh
	})
	time.Sleep(100 * time.Millisecond)

	// Fill the queue.
	for i := 0; i < queueLength; i++ {
		require.NoError(t, q.submit(func() {}))
	}

	require.ErrorIs(t, q.submit(func() {}), errAsyncQueueFull)
}

func newBatchingQueueForTest(t *testing.T, handler batchingQueueResultHandler, maxAge time.Duration) (*batchingQueue, *mockMemcachedClientBackend) {
	t.Helper()

	client := newMockMemcachedClientBackend()

	q := newBatchingQueue(
		client,
		handler,
		128,          // queue size
		1,            // worker concurrency
		1,            // set-multi batch size
		1024,         // flush for 1024 entries, purposefully high
		16*1024*1024, // flush for 16MB of entries, purposefully high
		maxAge,       // flush for entries older than this
	)

	t.Cleanup(q.stop)
	return q, client
}

func TestBatchingQueue_Submit_FlushByCount(t *testing.T) {
	handler := newBlockingMockBatchingQueueResultHandler()
	q, client := newBatchingQueueForTest(t, handler, time.Minute)
	q.flushEntries = 2

	require.NoError(t, q.submit(&memcache.Item{
		Key:        "key-1",
		Expiration: 300,
		Value:      []byte("hello"),
	}))

	calls := client.callsTo("SetMulti")
	require.Empty(t, calls, "Expected no calls to SetMulti, got %+v", calls)

	require.NoError(t, q.submit(&memcache.Item{
		Key:        "key-2",
		Expiration: 300,
		Value:      []byte("world"),
	}))

	// Wait for a worker to pick up batch and write it to the cache backend.
	<-handler.Started
	close(handler.Wait)

	calls = client.callsTo("SetMulti")
	require.Len(t, calls, 1, "Expected one SetMultiCall, got %+v", calls)
}

func TestBatchingQueue_Submit_FlushBySize(t *testing.T) {
	handler := newBlockingMockBatchingQueueResultHandler()
	q, client := newBatchingQueueForTest(t, handler, time.Minute)
	q.flushSize = 16

	// 5b key + 5b payload, shouldn't cause a flush.
	require.NoError(t, q.submit(&memcache.Item{
		Key:        "key-1",
		Expiration: 300,
		Value:      []byte("hello"),
	}))

	calls := client.callsTo("SetMulti")
	require.Empty(t, calls, "Expected no calls to SetMulti, got %+v", calls)

	// 5b key + 5b payload, should cause a flush combined with previous write.
	require.NoError(t, q.submit(&memcache.Item{
		Key:        "key-2",
		Expiration: 300,
		Value:      []byte("world"),
	}))

	// Wait for a worker to pick up batch and write it to the cache backend.
	<-handler.Started
	close(handler.Wait)

	calls = client.callsTo("SetMulti")
	require.Len(t, calls, 1, "Expected one SetMultiCall, got %+v", calls)
}

func TestBatchingQueue_Submit_QueueFull(t *testing.T) {
	handler := newBlockingMockBatchingQueueResultHandler()
	q, _ := newBatchingQueueForTest(t, handler, time.Minute)
	q.flushEntries = 1

	// Register this cleanup function after creating the queue since we want
	// to unblock the handler at the end of the test before waiting for all
	// queue workers to stop.
	t.Cleanup(func() {
		close(handler.Wait)
	})

	// Completely fill the queue that workers pull batches off of including two
	// extra items. A single batch will be removed from the queue by our blocking
	// handler and we need an item in the current batch that isn't able to flush.
	for i := range cap(q.queueCh) + 2 {
		require.NoError(t, q.submit(&memcache.Item{
			Key:        fmt.Sprintf("key-%d", i),
			Expiration: 300,
			Value:      []byte("hello"),
		}))

		// Make sure the handler has started running (and blocking forever) so it's
		// able to pull a batch off of the queue.
		<-handler.Started
	}

	require.ErrorIs(t, q.submit(&memcache.Item{
		Key:        "key-final",
		Expiration: 300,
		Value:      []byte("hello"),
	}), errAsyncQueueFull)
}

func TestBatchingQueue_Run_FlushByAge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler := newBlockingMockBatchingQueueResultHandler()
		q, client := newBatchingQueueForTest(t, handler, time.Minute)
		// Leave the defaults for max entries and size, we want to trigger based on entry age.

		require.NoError(t, q.submit(&memcache.Item{
			Key:        "key-1",
			Expiration: 300,
			Value:      []byte("hello"),
		}))

		calls := client.callsTo("SetMulti")
		require.Empty(t, calls, "Expected no calls to SetMulti, got %+v", calls)

		// The worker thread runs every period/2 so double the period gives it several
		// chances to flush a batch based on the age of the entry.
		time.Sleep(2 * time.Minute)

		// Wait for a worker to pick up batch and write it to the cache backend.
		<-handler.Started
		close(handler.Wait)

		calls = client.callsTo("SetMulti")
		require.Len(t, calls, 1, "Expected one SetMultiCall, got %+v", calls)
	})
}

type blockingMockBatchingQueueResultHandler struct {
	Started chan struct{}
	Wait    chan struct{}
	once    sync.Once
}

func newBlockingMockBatchingQueueResultHandler() *blockingMockBatchingQueueResultHandler {
	return &blockingMockBatchingQueueResultHandler{
		Started: make(chan struct{}),
		Wait:    make(chan struct{}),
	}
}

func (m *blockingMockBatchingQueueResultHandler) handle(batchDetails) {
	m.once.Do(func() {
		close(m.Started)
	})
	// Blocks until we close Wait.
	<-m.Wait
}
