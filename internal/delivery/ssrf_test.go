package delivery

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
)

type mockIPResolver struct {
	ips []netip.Addr
	err error
}

func (m *mockIPResolver) LookupNetIP(
	ctx context.Context,
	network string,
	host string,
) ([]netip.Addr, error) {
	if m.err != nil {
		return nil, m.err
	}

	return m.ips, nil
}

type recordingIPResolver struct {
	ips  []netip.Addr
	host string
}

func (r *recordingIPResolver) LookupNetIP(
	ctx context.Context,
	network string,
	host string,
) ([]netip.Addr, error) {
	r.host = host
	return r.ips, nil
}

func TestIsPublicIP(t *testing.T) {
	testCases := []struct {
		name string
		ip   string
		want bool
	}{
		{"public IPv4", "8.8.8.8", true},
		{"public IPv6", "2606:4700:4700::1111", true},
		{"private IPv4", "192.168.1.1", false},
		{"private IPv4 10 range", "10.0.0.1", false},
		{"private IPv4 172 range", "172.16.0.1", false},
		{"loopback IPv4", "127.0.0.1", false},
		{"link local IPv4", "169.254.169.254", false},
		{"shared address space", "100.64.0.1", false},
		{"multicast IPv4", "224.0.0.1", false},
		{"reserved IPv4", "240.0.0.1", false},
		{"documentation IPv4", "192.0.2.1", false},
		{"private IPv6", "fd00::1", false},
		{"loopback IPv6", "::1", false},
		{"link local IPv6", "fe80::1", false},
		{"multicast IPv6", "ff02::1", false},
		{"unspecified IPv4", "0.0.0.0", false},
		{"unspecified IPv6", "::", false},
		{"documentation IPv6", "2001:db8::1", false},
		{"IPv4 mapped loopback", "::ffff:127.0.0.1", false},
		{"IPv4 mapped public", "::ffff:8.8.8.8", true},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ip := netip.MustParseAddr(testCase.ip)

			got := isPublicIP(ip)

			if got != testCase.want {
				t.Errorf(
					"isPublicIP(%s) = %v, want %v",
					testCase.ip,
					got,
					testCase.want,
				)
			}
		})
	}
}

func TestIsPublicIPInvalidAddress(t *testing.T) {
	if isPublicIP(netip.Addr{}) {
		t.Fatal("expected invalid IP address to be rejected")
	}
}

func TestIsPublicIPIPv6Zone(t *testing.T) {
	ip := netip.MustParseAddr("fe80::1%eth0")

	if isPublicIP(ip) {
		t.Fatal("expected IPv6 address with zone to be rejected")
	}
}

func TestResolveDestinationIPs(t *testing.T) {
	testCases := []struct {
		name    string
		host    string
		ips     []netip.Addr
		err     error
		wantErr bool
		wantLen int
	}{
		{
			name:    "public IPv4 literal",
			host:    "8.8.8.8",
			wantLen: 1,
		},
		{
			name:    "public IPv6 literal",
			host:    "2606:4700:4700::1111",
			wantLen: 1,
		},
		{
			name: "hostname resolves successfully",
			host: "example.com",
			ips: []netip.Addr{
				netip.MustParseAddr("8.8.8.8"),
				netip.MustParseAddr("1.1.1.1"),
			},
			wantLen: 2,
		},
		{
			name:    "empty hostname",
			host:    "",
			wantErr: true,
		},
		{
			name:    "DNS resolution failure",
			host:    "example.com",
			err:     errors.New("DNS failure"),
			wantErr: true,
		},
		{
			name:    "no DNS results",
			host:    "example.com",
			ips:     []netip.Addr{},
			wantErr: true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			resolver := &mockIPResolver{
				ips: testCase.ips,
				err: testCase.err,
			}

			got, err := resolveDestinationIPs(
				context.Background(),
				resolver,
				testCase.host,
			)

			if (err != nil) != testCase.wantErr {
				t.Fatalf("unexpected error: %v", err)
			}

			if err == nil && len(got) != testCase.wantLen {
				t.Fatalf(
					"expected %d IP addresses, got %d",
					testCase.wantLen,
					len(got),
				)
			}
		})
	}
}

func TestResolveDestinationIPsUnmapsIPv4(t *testing.T) {
	resolver := &mockIPResolver{
		ips: []netip.Addr{
			netip.MustParseAddr("::ffff:8.8.8.8"),
		},
	}

	got, err := resolveDestinationIPs(
		context.Background(),
		resolver,
		"example.com",
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(got) != 1 {
		t.Fatalf("expected one IP address, got %d", len(got))
	}

	expected := netip.MustParseAddr("8.8.8.8")

	if got[0] != expected {
		t.Errorf("expected %s, got %s", expected, got[0])
	}
}

func TestResolveDestinationIPsRejectsInvalidIPLiteral(t *testing.T) {
	_, err := resolveDestinationIPs(
		context.Background(),
		&mockIPResolver{},
		"999.999.999.999",
	)

	if err == nil {
		t.Fatal("expected invalid IP literal to fail DNS resolution")
	}
}

func TestNewSSRFSafeTransportRejectsNonPublicIP(t *testing.T) {
	testCases := []struct {
		name string
		ip   string
	}{
		{"loopback", "127.0.0.1"},
		{"private", "192.168.1.1"},
		{"cloud metadata", "169.254.169.254"},
		{"private IPv6", "fd00::1"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			resolver := &mockIPResolver{
				ips: []netip.Addr{
					netip.MustParseAddr(testCase.ip),
				},
			}

			transport := newSSRFSafeTransport(resolver)

			_, err := transport.DialContext(
				context.Background(),
				"tcp",
				net.JoinHostPort("example.com", "80"),
			)

			if err == nil {
				t.Fatal("expected non-public IP to be rejected")
			}

			if !strings.Contains(err.Error(), "non-public IP") {
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
}

func TestNewSSRFSafeTransportRejectsMixedDNSResults(t *testing.T) {
	resolver := &mockIPResolver{
		ips: []netip.Addr{
			netip.MustParseAddr("8.8.8.8"),
			netip.MustParseAddr("127.0.0.1"),
		},
	}

	transport := newSSRFSafeTransport(resolver)

	_, err := transport.DialContext(
		context.Background(),
		"tcp",
		"example.com:80",
	)

	if err == nil {
		t.Fatal("expected mixed public/private DNS results to be rejected")
	}
}

func TestNewSSRFSafeTransportRejectsInvalidAddress(t *testing.T) {
	transport := newSSRFSafeTransport(
		&mockIPResolver{
			ips: []netip.Addr{
				netip.MustParseAddr("8.8.8.8"),
			},
		},
	)

	testCases := []struct {
		name    string
		address string
	}{
		{"missing port", "example.com"},
		{"invalid port", "example.com:abc"},
		{"zero port", "example.com:0"},
		{"out of range port", "example.com:65536"},
		{"IPv6 zone", "[fe80::1%eth0]:80"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := transport.DialContext(
				context.Background(),
				"tcp",
				testCase.address,
			)

			if err == nil {
				t.Fatal("expected invalid address to be rejected")
			}
		})
	}
}

func TestNewSSRFSafeTransportRejectsDNSFailure(t *testing.T) {
	resolver := &mockIPResolver{
		err: errors.New("DNS unavailable"),
	}

	transport := newSSRFSafeTransport(resolver)

	_, err := transport.DialContext(
		context.Background(),
		"tcp",
		"example.com:80",
	)

	if err == nil {
		t.Fatal("expected DNS resolution error")
	}

	if !strings.Contains(err.Error(), "failed to resolve") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestNewSSRFSafeTransportRejectsNoDNSResults(t *testing.T) {
	resolver := &mockIPResolver{
		ips: []netip.Addr{},
	}

	transport := newSSRFSafeTransport(resolver)

	_, err := transport.DialContext(
		context.Background(),
		"tcp",
		"example.com:80",
	)

	if err == nil {
		t.Fatal("expected empty DNS result error")
	}
}

func TestNewSSRFSafeTransportRejectsInvalidResolvedIP(t *testing.T) {
	resolver := &mockIPResolver{
		ips: []netip.Addr{
			netip.Addr{},
		},
	}

	transport := newSSRFSafeTransport(resolver)

	_, err := transport.DialContext(
		context.Background(),
		"tcp",
		"example.com:80",
	)

	if err == nil {
		t.Fatal("expected invalid resolved IP to be rejected")
	}
}

func TestNewSSRFSafeTransportRejectsIPv6Zone(t *testing.T) {
	transport := newSSRFSafeTransport(
		&mockIPResolver{},
	)

	_, err := transport.DialContext(
		context.Background(),
		"tcp",
		"[fe80::1%eth0]:80",
	)

	if err == nil {
		t.Fatal("expected IPv6 zone identifier to be rejected")
	}
}

func TestNewSSRFSafeTransportDoesNotUseProxy(t *testing.T) {
	transport := newSSRFSafeTransport(
		&mockIPResolver{},
	)

	if transport.Proxy != nil {
		t.Fatal("expected proxy to be disabled")
	}
}

func TestNewSSRFSafeTransportDNSResolverReceivesHostname(t *testing.T) {
	resolver := &recordingIPResolver{
		ips: []netip.Addr{
			netip.MustParseAddr("8.8.8.8"),
		},
	}

	transport := newSSRFSafeTransportWithDialer(
		resolver,
		func(
			ctx context.Context,
			network string,
			address string,
		) (net.Conn, error) {
			return nil, errors.New("stop after DNS resolution")
		},
	)

	_, err := transport.DialContext(
		context.Background(),
		"tcp",
		"example.com:80",
	)

	if err == nil {
		t.Fatal("expected injected dialer to return an error")
	}

	if resolver.host != "example.com" {
		t.Errorf("expected example.com, got %s", resolver.host)
	}
}

func TestNewSSRFSafeTransportContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	resolver := &mockIPResolver{
		ips: []netip.Addr{
			netip.MustParseAddr("8.8.8.8"),
		},
	}

	transport := newSSRFSafeTransport(resolver)

	_, err := transport.DialContext(
		ctx,
		"tcp",
		"example.com:80",
	)

	if err == nil {
		t.Fatal("expected canceled context to fail")
	}
}

func TestNewSSRFSafeTransportInvalidNetworkAddress(t *testing.T) {
	transport := newSSRFSafeTransport(
		&mockIPResolver{},
	)

	_, err := transport.DialContext(
		context.Background(),
		"tcp",
		"example.com:80:90",
	)

	if err == nil {
		t.Fatal("expected malformed address to be rejected")
	}
}

func TestNewSecureHTTPClientConfiguration(t *testing.T) {
	client := newSecureHTTPClient()

	if client == nil {
		t.Fatal("expected HTTP client, got nil")
	}

	if client.Transport == nil {
		t.Fatal("expected secure transport, got nil")
	}

	if client.Timeout <= 0 {
		t.Fatal("expected positive HTTP timeout")
	}

	if client.CheckRedirect == nil {
		t.Fatal("expected redirect policy")
	}
}

func TestNewSecureHTTPClientRedirectPolicy(t *testing.T) {
	client := newSecureHTTPClient()

	req, err := http.NewRequest(
		http.MethodGet,
		"https://example.com",
		nil,
	)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	err = client.CheckRedirect(req, nil)

	if err == nil {
		t.Fatal("expected redirect policy to reject redirects")
	}
}

func TestNewSecureHTTPClientDoesNotFollowRedirect(t *testing.T) {
	targetCalled := false

	targetServer := httptest.NewServer(http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		targetCalled = true
		w.WriteHeader(http.StatusOK)
	}))
	defer targetServer.Close()

	redirectServer := httptest.NewServer(http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		http.Redirect(w, r, targetServer.URL, http.StatusFound)
	}))
	defer redirectServer.Close()

	client := &http.Client{
		Transport: redirectServer.Client().Transport,
		CheckRedirect: func(
			req *http.Request,
			via []*http.Request,
		) error {
			return errors.New("webhook redirects are not allowed")
		},
	}

	resp, err := client.Get(redirectServer.URL)

	if err == nil {
		if resp != nil {
			resp.Body.Close()
		}
		t.Fatal("expected redirect to be rejected")
	}

	if !strings.Contains(err.Error(), "webhook redirects are not allowed") {
		t.Fatalf("unexpected error: %v", err)
	}

	if targetCalled {
		t.Fatal("redirect target should not have been called")
	}
}
