// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Thanos Authors.

package cache

import (
	"net"
	"slices"

	"github.com/cespare/xxhash/v2"
	"github.com/grafana/gomemcache/memcache"
	"go.uber.org/atomic"
)

// MemcachedJumpHashSelector implements the memcache.ServerSelector
// interface, utilizing a jump hash to distribute keys to servers.
//
// While adding or removing servers only requires 1/N keys to move,
// servers are treated as a stack and can only be pushed/popped.
// Therefore, MemcachedJumpHashSelector works best for servers
// with consistent DNS names where the naturally sorted order
// is predictable (ie. Kubernetes statefulsets).
type MemcachedJumpHashSelector struct {
	addrs atomic.Pointer[[]net.Addr]
}

// SetServers changes a MemcachedJumpHashSelector's set of servers at runtime.
func (s *MemcachedJumpHashSelector) SetServers(servers SortedServerList) error {
	addrs := slices.Clone(servers.addrs)
	s.addrs.Store(&addrs)
	return nil
}

// PickServer returns the server address that a given item
// should be sharded onto.
func (s *MemcachedJumpHashSelector) PickServer(key string) (net.Addr, error) {
	addrs := s.servers()

	// No need of a jump hash in case of 0 or 1 servers.
	if len(addrs) == 0 {
		return nil, memcache.ErrNoServers
	}
	if len(addrs) == 1 {
		return addrs[0], nil
	}

	// Pick a server using the jump hash.
	cs := xxhash.Sum64String(key)
	idx := jumpHash(cs, len(addrs))
	picked := addrs[idx]
	return picked, nil
}

// Each iterates over each server and calls the given function.
// If f returns a non-nil error, iteration will stop and that
// error will be returned.
func (s *MemcachedJumpHashSelector) Each(f func(net.Addr) error) error {
	for _, a := range s.servers() {
		if err := f(a); nil != err {
			return err
		}
	}
	return nil
}

func (s *MemcachedJumpHashSelector) servers() []net.Addr {
	if p := s.addrs.Load(); p != nil {
		return *p
	}
	return nil
}
