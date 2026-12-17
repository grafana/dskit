package cache

import (
	"net"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/grafana/gomemcache/memcache"
	"github.com/stretchr/testify/require"
)

func BenchmarkMemcachedJumpHashSelector_PickServer(b *testing.B) {
	servers := []string{
		"localhost:11211",
		"localhost:11212",
		"localhost:11213",
		"localhost:11214",
		"localhost:11215",
		"localhost:11216",
		"localhost:11217",
		"localhost:11218",
		"localhost:11219",
		"localhost:11220",
		"localhost:11221",
		"localhost:11222",
		"localhost:11223",
		"localhost:11224",
		"localhost:11225",
		"localhost:11226",
		"localhost:11227",
		"localhost:11228",
		"localhost:11229",
		"localhost:11230",
	}

	sorted, err := NewSortedServerList(servers...)
	require.NoError(b, err)

	selector := &MemcachedJumpHashSelector{}
	require.NoError(b, selector.SetServers(sorted))

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := selector.PickServer("some-key")
		if err != nil {
			require.NoError(b, err)
		}
	}
}

func BenchmarkMemcachedJumpHashSelector_PickServerParallel(b *testing.B) {
	var servers []string
	for port := 11211; port <= 11230; port++ {
		servers = append(servers, "localhost:"+strconv.Itoa(port))
	}

	sorted, err := NewSortedServerList(servers...)
	require.NoError(b, err)

	selector := &MemcachedJumpHashSelector{}
	require.NoError(b, selector.SetServers(sorted))

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := selector.PickServer("some-key")
			if err != nil {
				require.NoError(b, err)
			}
		}
	})
}

func TestMemcachedJumpHashSelector_ZeroValue(t *testing.T) {
	var selector MemcachedJumpHashSelector

	_, err := selector.PickServer("some-key")
	require.ErrorIs(t, err, memcache.ErrNoServers)
	require.NoError(t, selector.Each(func(net.Addr) error {
		t.Fatal("unexpected server")
		return nil
	}))

	sorted, err := NewSortedServerList()
	require.NoError(t, err)

	require.NoError(t, selector.SetServers(sorted))
	_, err = selector.PickServer("some-key")
	require.ErrorIs(t, err, memcache.ErrNoServers)
}

func TestMemcachedJumpHashSelector_ConcurrentSetServersAndReads(t *testing.T) {
	small := []string{"127.0.0.1:11211", "127.0.0.1:11212"}
	large := []string{"127.0.0.1:11211", "127.0.0.1:11212", "127.0.0.1:11213", "127.0.0.1:11214"}

	sorted, err := NewSortedServerList(small...)
	require.NoError(t, err)

	selector := &MemcachedJumpHashSelector{}
	require.NoError(t, selector.SetServers(sorted))

	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}

				addr, err := selector.PickServer(strconv.Itoa(i))
				if err != nil {
					t.Errorf("PickServer: %v", err)
					return
				}
				if !slices.Contains(large, addr.String()) {
					t.Errorf("PickServer returned unknown server %s", addr)
					return
				}

				var seen []string
				if err := selector.Each(func(a net.Addr) error {
					seen = append(seen, a.String())
					return nil
				}); err != nil {
					t.Errorf("Each: %v", err)
					return
				}
				if !slices.Equal(seen, small) && !slices.Equal(seen, large) {
					t.Errorf("Each returned inconsistent servers %v", seen)
					return
				}
			}
		})
	}

	for i := range 1000 {
		servers := small
		if i%2 == 1 {
			servers = large
		}

		sorted, err := NewSortedServerList(servers...)
		require.NoError(t, err)

		require.NoError(t, selector.SetServers(sorted))
	}
	close(stop)
	readers.Wait()
}
