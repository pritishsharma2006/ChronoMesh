package worker

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"time"
)

var errPolicy = errors.New("destination rejected")
var errDNS = errors.New("resolution failed")

// Restrict IPv6 to ordinary global unicast. This excludes translation,
// discard, link-local and site-local prefixes outside 2000::/3 too.
var globalV6 = netip.MustParsePrefix("2000::/3")

// Conservative exclusions from the IANA special-purpose registries, plus
// cloud infrastructure addresses that can appear globally routable.
var special = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("168.63.129.16/32"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.31.196.0/24"),
	netip.MustParsePrefix("192.52.193.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("192.175.48.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("2620:4f:8000::/48"),
	netip.MustParsePrefix("3fff::/20"),
	netip.MustParsePrefix("fd00:ec2::254/128"),
	netip.MustParsePrefix("fd20:ce::254/128"),
}

type destinations struct {
	trusted []netip.AddrPort
	lookup  func(context.Context, string, string) ([]netip.Addr, error)
	dial    func(context.Context, string, string) (net.Conn, error)
}

func (d destinations) permits(ip netip.Addr, port uint16, literal bool) bool {
	if !ip.IsValid() || ip.Zone() != "" {
		return false
	}
	ip = ip.Unmap()
	for _, prefix := range special {
		if prefix.Contains(ip) {
			return false
		}
	}
	if ip.IsPrivate() || ip.IsLoopback() {
		// A third-party hostname cannot opt into a trusted internal service via DNS.
		return literal && slices.Contains(d.trusted, netip.AddrPortFrom(ip, port))
	}
	return ip.IsGlobalUnicast() && (ip.Is4() || globalV6.Contains(ip))
}

type requestContextKey struct{}

func (d destinations) dialContext(ctx context.Context, network, address string) (net.Conn, error) {
	// Transport detaches dial cancellation for possible connection reuse. Each
	// execution gets a fresh connection, so also honor the original request.
	if req, ok := ctx.Value(requestContextKey{}).(context.Context); ok {
		ctx = req
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	host, raw, err := net.SplitHostPort(address)
	if err != nil {
		return nil, errPolicy
	}
	port, err := strconv.ParseUint(raw, 10, 16)
	if err != nil || port == 0 {
		return nil, errPolicy
	}
	literal, parseErr := netip.ParseAddr(host)
	ips := []netip.Addr{literal}
	if parseErr != nil {
		ips, err = d.lookup(ctx, "ip", host)
		if err != nil || len(ips) == 0 {
			return nil, errDNS
		}
	}
	for _, ip := range ips {
		if !d.permits(ip, uint16(port), parseErr == nil) {
			return nil, errPolicy
		}
	}
	// Dial a numeric endpoint from this answer set. The original URL still
	// controls the Host header, TLS SNI and certificate verification.
	return d.dial(ctx, network, netip.AddrPortFrom(ips[0].Unmap(), uint16(port)).String())
}
