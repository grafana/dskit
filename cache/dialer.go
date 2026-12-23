package cache

import (
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/failsafe-go/failsafe-go/adaptivethrottler"
	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
)

type throttledDialer struct {
	wrapped              func(network, address string, timeout time.Duration) (net.Conn, error)
	thresholdPeriod      time.Duration
	maxRejectionRate     float64
	failureRateThreshold float64
	executionThreshold   uint
	logger               log.Logger

	throttles    map[string]adaptivethrottler.AdaptiveThrottler[net.Conn]
	throttlesMtx sync.Mutex
}

func newThrottledDialer(
	thresholdPeriod time.Duration,
	maxRejectionRate float64,
	failureRateThreshold float64,
	executionThreshold uint,
	logger log.Logger,
	wrapped func(network, address string, timeout time.Duration) (net.Conn, error),
) *throttledDialer {
	if wrapped == nil {
		wrapped = net.DialTimeout
	}

	return &throttledDialer{
		wrapped:              wrapped,
		thresholdPeriod:      thresholdPeriod,
		maxRejectionRate:     maxRejectionRate,
		failureRateThreshold: failureRateThreshold,
		executionThreshold:   executionThreshold,
		logger:               logger,
	}
}

func (d *throttledDialer) SetServers(servers SortedServerList) error {
	throttles := make(map[string]adaptivethrottler.AdaptiveThrottler[net.Conn], len(servers.addrs))

	d.throttlesMtx.Lock()
	defer d.throttlesMtx.Unlock()

	for _, addr := range servers.addrs {
		// The Memcached client passes the `net.Addr.String()` to the dial method so
		// our map must be keyed by the same string representation of the address.
		addrStr := addr.String()

		if throttle, ok := d.throttles[addrStr]; ok {
			throttles[addrStr] = throttle
		} else {
			// We don't specify any specific errors to treat as failures. We want the default
			// behavior of treating any error (during connection to a server) as a failures.
			throttles[addrStr] = adaptivethrottler.NewBuilder[net.Conn]().
				WithFailureRateThreshold(d.failureRateThreshold, d.executionThreshold, d.thresholdPeriod).
				WithMaxRejectionRate(d.maxRejectionRate).
				Build()
		}
	}

	d.throttles = throttles
	return nil
}

func (d *throttledDialer) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	// Hold the lock when getting the throttle associated with this address but
	// release it immediately so we aren't holding it while doing network operations.
	d.throttlesMtx.Lock()
	throttle, ok := d.throttles[address]
	d.throttlesMtx.Unlock()

	if !ok {
		// The list of servers for the throttledDialer are periodically updated at the same
		// time as the list of servers for the server selector. However, they are updated in
		// separate calls so there is a brief period of time that they may have different lists
		// of servers. Allow the connection attempt in that case. The list of Memcached servers
		// doesn't change often so this should be rare.
		level.Info(d.logger).Log("msg", "no MemcachedClient connection throttle available for server; this should not happen outside of rollouts", "network", network, "address", address)
		return d.wrapped(network, address, timeout)
	}

	if err := throttle.AcquirePermit(); err != nil {
		return nil, fmt.Errorf("%w: %s host %s: %s", ErrConnectionRejected, network, address, err)
	}

	conn, err := d.wrapped(network, address, timeout)
	if err != nil {
		throttle.RecordError(err)
	} else {
		throttle.RecordSuccess()
	}

	return conn, err
}
