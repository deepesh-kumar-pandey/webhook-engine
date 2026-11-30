package delivery

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"
)

type ipResolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

type dialContextFunc func(
	ctx context.Context,
	network string,
	address string,
) (net.Conn, error)

var blockedIPPrefixes = []netip.Prefix{
	// IPv4 private, shared, loopback, link-local and reserved ranges.
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("224.0.0.0/4"),
	netip.MustParsePrefix("240.0.0.0/4"),

	// IPv6 special-purpose and non-public ranges.
	netip.MustParsePrefix("::/128"),
	netip.MustParsePrefix("::1/128"),
	netip.MustParsePrefix("::ffff:0:0/96"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"),
	netip.MustParsePrefix("ff00::/8"),
}

func newSSRFSafeTransport(resolver ipResolver) *http.Transport {
	dialer := &net.Dialer{
		Timeout: 10 * time.Second,
	}

	return newSSRFSafeTransportWithDialer(resolver, dialer.DialContext)
}

func newSSRFSafeTransportWithDialer(
	resolver ipResolver,
	dialContext dialContextFunc,
) *http.Transport {
	if resolver == nil {
		resolver = net.DefaultResolver
	}

	return &http.Transport{
		Proxy: nil,
		DialContext: func(
			ctx context.Context,
			network string,
			address string,
		) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, fmt.Errorf("invalid destination address: %w", err)
			}

			portNumber, err := strconv.Atoi(port)
			if err != nil || portNumber < 1 || portNumber > 65535 {
				return nil, fmt.Errorf("invalid destination port: %q", port)
			}

			if strings.Contains(host, "%") {
				return nil, fmt.Errorf("IPv6 zone identifiers are not allowed")
			}

			ips, err := resolveDestinationIPs(ctx, resolver, host)
			if err != nil {
				return nil, err
			}

			for _, ip := range ips {
				if !isPublicIP(ip) {
					return nil, fmt.Errorf(
						"destination resolves to a non-public IP address: %s",
						ip,
					)
				}
			}

			var lastErr error

			for _, ip := range ips {
				target := net.JoinHostPort(ip.String(), port)

				conn, err := dialContext(ctx, network, target)
				if err == nil {
					return conn, nil
				}

				lastErr = err
			}

			return nil, fmt.Errorf(
				"failed to connect to validated destination: %w",
				lastErr,
			)
		},
	}
}

func resolveDestinationIPs(
	ctx context.Context,
	resolver ipResolver,
	host string,
) ([]netip.Addr, error) {
	if ip, err := netip.ParseAddr(host); err == nil {
		ip = ip.Unmap()

		if !ip.IsValid() {
			return nil, fmt.Errorf("invalid destination IP address")
		}

		return []netip.Addr{ip}, nil
	}

	if host == "" {
		return nil, fmt.Errorf("destination hostname is empty")
	}

	ips, err := resolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to resolve destination hostname %q: %w",
			host,
			err,
		)
	}

	if len(ips) == 0 {
		return nil, fmt.Errorf(
			"destination hostname %q resolved to no IP addresses",
			host,
		)
	}

	for i := range ips {
		ips[i] = ips[i].Unmap()
	}

	return ips, nil
}

func isPublicIP(ip netip.Addr) bool {
	if !ip.IsValid() || ip.Zone() != "" {
		return false
	}

	ip = ip.Unmap()

	if !ip.IsGlobalUnicast() ||
		ip.IsPrivate() ||
		ip.IsLoopback() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip.IsUnspecified() {
		return false
	}

	for _, prefix := range blockedIPPrefixes {
		if prefix.Contains(ip) {
			return false
		}
	}

	return true
}

func newSecureHTTPClient() *http.Client {
	return &http.Client{
		Transport: newSSRFSafeTransport(nil),
		Timeout:   15 * time.Second,
		CheckRedirect: func(
			req *http.Request,
			via []*http.Request,
		) error {
			return fmt.Errorf("webhook redirects are not allowed")
		},
	}
}
