package resilient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"time"
)

// WithSSRFTransportDial makes the guard connect with the DialContext (or Dial) the transport already has, such as one
// that dials through a tunnel or from a chosen interface, instead of replacing it. Without it, a transport's own dial
// function is dropped. It takes precedence over WithSSRFDialer, whose dialer is then used only when the transport has no
// dial function, and for its Resolver.
//
// The guard resolves the host itself (see WithSSRFResolver) and gives the dial function an IP address and port that it
// has checked, never a name. A host that resolves to any address that is refused is refused whole, without dialing,
// which is stricter than the guard is without this option. The addresses are tried in order, the next once the one before it has failed or
// hasn't connected within 250ms (RFC 8305), so a dial function may be called concurrently, and the context of the ones
// that lose is cancelled. The remote address of the connection is checked too, before anything is sent on it, so a dial
// function must return a connection whose RemoteAddr is the server's IP address and port.
func WithSSRFTransportDial() SSRFOption {
	return func(g *ssrfGuard) { g.transportDial = true }
}

// WithSSRFResolver makes the guard resolve host names with r, instead of the Resolver of its dialer. The guard then
// checks and tries the addresses as WithSSRFTransportDial describes, whether or not that option is given.
func WithSSRFResolver(r SSRFResolver) SSRFOption {
	return func(g *ssrfGuard) { g.resolver = r }
}

// guardedDial returns the dial function of the connections the guard checks, for a transport whose own is base; nil for
// none.
func (g *ssrfGuard) guardedDial(base dialFunc) dialFunc {
	if !g.resolvesItself() {
		return g.guardedDialer().DialContext
	}

	if !g.transportDial || base == nil {
		base = g.dialer.DialContext
	}

	return func(ctx context.Context, network, address string) (net.Conn, error) {
		targets, err := g.resolve(ctx, network, address)
		if err != nil {
			return nil, err
		}

		return g.dialStaggered(ctx, base, network, targets)
	}
}

// resolvesItself reports whether the guard resolves names before dialing, rather than leaving it to its dialer and
// checking each address in ControlContext.
func (g *ssrfGuard) resolvesItself() bool { return g.transportDial || g.resolver != nil }

// transportDialFunc returns t's dial function, or nil if it has none.
func transportDialFunc(t *http.Transport) dialFunc {
	if t.DialContext != nil {
		return t.DialContext
	}

	if dial := t.Dial; dial != nil { //nolint:staticcheck // Dial still works, so it must be kept.
		return func(_ context.Context, network, address string) (net.Conn, error) { return dial(network, address) }
	}

	return nil
}

// lookup resolves host with the guard's resolver.
func (g *ssrfGuard) lookup(ctx context.Context, network, host string) ([]netip.Addr, error) {
	switch {
	case g.resolver != nil:
		return g.resolver.LookupNetIP(ctx, network, host)
	case g.dialer.Resolver != nil:
		return g.dialer.Resolver.LookupNetIP(ctx, network, host)
	}

	return net.DefaultResolver.LookupNetIP(ctx, network, host)
}

// resolve returns every address and port that address stands for, all of which the guard lets through.
func (g *ssrfGuard) resolve(ctx context.Context, network, address string) ([]string, error) {
	host, service, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrSSRFBlocked, err)
	}

	port, err := net.DefaultResolver.LookupPort(ctx, network, service)
	if err != nil {
		return nil, err
	}

	var addrs []netip.Addr

	if addr, perr := netip.ParseAddr(host); perr == nil {
		addrs = []netip.Addr{addr}
	} else {
		ipNetwork := "ip"

		switch network {
		case "tcp4":
			ipNetwork = "ip4"
		case "tcp6":
			ipNetwork = "ip6"
		}

		if addrs, err = g.lookup(ctx, ipNetwork, host); err != nil {
			return nil, err
		}
	}

	if len(addrs) == 0 {
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}

	targets := make([]string, len(addrs))

	for i, addr := range addrs {
		if err := g.check(addr); err != nil {
			return nil, fmt.Errorf("%s: %w", host, err)
		}

		//nolint:gosec // LookupPort returns a port in range.
		targets[i] = netip.AddrPortFrom(addr.Unmap(), uint16(port)).String()
	}

	return targets, nil
}

type dialResult struct {
	conn net.Conn
	err  error
}

// dialStaggered dials targets in order, starting the next once the one before has failed or ssrfDialDelay has passed. It
// returns the first connection, if the guard lets its remote address through; the others are cancelled, and closed if
// they connect anyway.
func (g *ssrfGuard) dialStaggered(ctx context.Context, dial dialFunc, network string, targets []string) (net.Conn, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		results       = make(chan dialResult, len(targets))
		errs          []error
		next, pending int
	)

	defer func() {
		go func(pending int) {
			for range pending {
				if r := <-results; r.conn != nil {
					r.conn.Close()
				}
			}
		}(pending)
	}()

	timer := time.NewTimer(0)
	defer timer.Stop()

	for next < len(targets) || pending > 0 {
		var start <-chan time.Time
		if next < len(targets) {
			start = timer.C
		}

		select {
		case <-start:
			go func(target string) {
				conn, err := dial(ctx, network, target)
				if conn == nil && err == nil {
					err = errors.New("client: the dial function returned neither a connection nor an error")
				}

				results <- dialResult{conn: conn, err: err}
			}(targets[next])

			next++
			pending++

			timer.Reset(ssrfDialDelay)
		case r := <-results:
			pending--

			if r.err != nil {
				errs = append(errs, r.err)

				timer.Reset(0)

				continue
			}

			if err := g.checkConn(r.conn); err != nil {
				r.conn.Close()
				return nil, err
			}

			return r.conn, nil
		case <-ctx.Done():
			return nil, errors.Join(append(errs, ctx.Err())...)
		}
	}

	if len(errs) == 1 {
		return nil, errs[0]
	}

	return nil, errors.Join(errs...)
}

// checkConn checks the address conn is connected to.
func (g *ssrfGuard) checkConn(conn net.Conn) error {
	remote := conn.RemoteAddr()
	if remote == nil {
		return fmt.Errorf("%w: the connection has no remote address", ErrSSRFBlocked)
	}

	ap, err := netip.ParseAddrPort(remote.String())
	if err != nil {
		return fmt.Errorf("%w: %s is not an IP address", ErrSSRFBlocked, remote)
	}

	return g.check(ap.Addr())
}
