package egress_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kenny0302/plaza/services/federation-svc/internal/egress"
)

func TestPublic(t *testing.T) {
	cases := []struct {
		addr string
		want bool
		why  string
	}{
		{"93.184.216.34", true, "ordinary public IPv4"},
		{"1.1.1.1", true, "ordinary public IPv4"},
		{"2606:4700:4700::1111", true, "ordinary public IPv6"},
		{"::ffff:93.184.216.34", true, "IPv4-mapped public"},
		{"100.63.255.255", true, "just below CGNAT"},
		{"100.128.0.0", true, "just above CGNAT"},
		{"198.17.255.255", true, "just below benchmarking"},
		{"198.20.0.0", true, "just above benchmarking"},
		{"172.15.255.255", true, "just below 172.16/12"},
		{"172.32.0.0", true, "just above 172.16/12"},
		{"64:ff9a::1", true, "next to NAT64, not in it"},

		{"127.0.0.1", false, "loopback"},
		{"127.255.255.254", false, "loopback /8"},
		{"::1", false, "loopback v6"},
		{"10.0.0.1", false, "RFC 1918"},
		{"172.16.0.1", false, "RFC 1918"},
		{"172.31.255.255", false, "RFC 1918"},
		{"192.168.1.1", false, "RFC 1918"},
		{"fc00::1", false, "unique local"},
		{"fd12:3456::1", false, "unique local"},
		{"169.254.169.254", false, "link-local (cloud metadata)"},
		{"fe80::1", false, "link-local v6"},
		{"fe80::1%eth0", false, "link-local v6 with zone"},
		{"0.0.0.0", false, "unspecified"},
		{"::", false, "unspecified v6"},
		{"0.1.2.3", false, "0.0.0.0/8"},
		{"224.0.0.1", false, "multicast"},
		{"239.255.255.255", false, "multicast"},
		{"ff02::1", false, "multicast v6"},
		{"ff01::1", false, "interface-local multicast"},
		{"255.255.255.255", false, "broadcast"},
		{"240.0.0.1", false, "reserved 240/4"},
		{"100.64.0.1", false, "CGNAT"},
		{"100.127.255.255", false, "CGNAT"},
		{"192.0.0.1", false, "192.0.0.0/24"},
		{"198.18.0.1", false, "benchmarking"},
		{"198.19.255.255", false, "benchmarking"},
		{"64:ff9b::7f00:1", false, "NAT64 of 127.0.0.1"},
		{"64:ff9b::a00:1", false, "NAT64 of 10.0.0.1"},
		// netip.Prefix.Contains is false for every zoned address, so a zone
		// must not be a way around the listed ranges.
		{"64:ff9b::7f00:1%eth0", false, "NAT64 with a zone"},

		{"::ffff:127.0.0.1", false, "IPv4-mapped loopback"},
		{"::ffff:10.0.0.1", false, "IPv4-mapped RFC 1918"},
		{"::ffff:169.254.169.254", false, "IPv4-mapped link-local"},
		{"::ffff:100.64.0.1", false, "IPv4-mapped CGNAT"},
		{"::ffff:0.0.0.0", false, "IPv4-mapped unspecified"},
		{"::ffff:240.0.0.1", false, "IPv4-mapped reserved"},
		{"::ffff:192.0.0.1", false, "IPv4-mapped 192.0.0.0/24"},
		{"::ffff:198.18.0.1", false, "IPv4-mapped benchmarking"},
		{"::ffff:224.0.0.1", false, "IPv4-mapped multicast"},
	}
	for _, tc := range cases {
		addr, err := netip.ParseAddr(tc.addr)
		if err != nil {
			t.Fatalf("bad test address %q: %v", tc.addr, err)
		}
		if got := egress.Public(addr); got != tc.want {
			t.Errorf("Public(%s) = %v, want %v (%s)", tc.addr, got, tc.want, tc.why)
		}
	}
	if egress.Public(netip.Addr{}) {
		t.Error("Public(zero Addr) = true")
	}
}

func TestCheckURL(t *testing.T) {
	long := "https://remote.example/" + strings.Repeat("a", egress.MaxURLBytes)
	atLimit := "https://remote.example/" + strings.Repeat("a", egress.MaxURLBytes-len("https://remote.example/"))

	cases := []struct {
		name               string
		url                string
		strict, permissive bool // accepted?
	}{
		{"public https", "https://remote.example/users/alice", true, true},
		{"public https with port", "https://remote.example:8443/inbox", true, true},
		{"public IP literal", "https://93.184.216.34/inbox", true, true},
		{"exactly at the length limit", atLimit, true, true},

		{"plain http", "http://remote.example/inbox", false, true},
		{"loopback literal", "https://127.0.0.1/inbox", false, true},
		{"loopback literal with port", "https://127.0.0.1:8443/inbox", false, true},
		{"loopback v6", "https://[::1]/inbox", false, true},
		{"private", "https://10.0.0.5/inbox", false, true},
		{"private 172.16/12", "https://172.16.3.4/inbox", false, true},
		{"private 192.168/16", "https://192.168.1.1/inbox", false, true},
		{"unique local v6", "https://[fd00::1]/inbox", false, true},
		{"link-local metadata", "https://169.254.169.254/latest", false, true},
		{"link-local v6 with zone", "https://[fe80::1%25eth0]/inbox", false, true},
		{"CGNAT", "https://100.64.0.1/inbox", false, true},
		{"NAT64 loopback", "https://[64:ff9b::7f00:1]/inbox", false, true},
		{"IPv4-mapped loopback", "https://[::ffff:127.0.0.1]/inbox", false, true},
		{"unspecified", "https://0.0.0.0/inbox", false, true},
		{"localhost", "https://localhost/inbox", false, true},
		{"localhost, any case, trailing dot", "https://LocalHost./inbox", false, true},
		{"subdomain of localhost", "https://plaza.localhost:8443/inbox", false, true},

		{"over the length limit", long, false, false},
		{"credentials", "https://user:pass@remote.example/inbox", false, false},
		{"not http", "ftp://remote.example/inbox", false, false},
		{"file", "file:///etc/passwd", false, false},
		{"no host", "https:///inbox", false, false},
		{"relative", "/inbox", false, false},
		{"no scheme", "remote.example/inbox", false, false},
		{"empty", "", false, false},
		{"NUL in URL", "https://remote.example/in\x00box", false, false},
		{"unparseable", "https://remote.example/%zz", false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := (egress.Policy{}).CheckURL(tc.url); (err == nil) != tc.strict {
				t.Errorf("strict CheckURL = %v, want accepted=%v", err, tc.strict)
			}
			if err := (egress.Policy{AllowInsecure: true}).CheckURL(tc.url); (err == nil) != tc.permissive {
				t.Errorf("AllowInsecure CheckURL = %v, want accepted=%v", err, tc.permissive)
			}
		})
	}
}

// loopbackServer is a server on 127.0.0.1, standing in for anything inside
// our own network, that counts the requests reaching it.
func loopbackServer(t *testing.T) (port string, hits *atomic.Int32) {
	t.Helper()
	hits = new(atomic.Int32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return port, hits
}

func get(t *testing.T, rt http.RoundTripper, url string) (*http.Response, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("build request for %q: %v", url, err)
	}
	return rt.RoundTrip(req)
}

// The URL check only sees the URL. These hosts all lead to the loopback
// server (or to another address inside our network) without being an IP
// literal the URL check can classify; only the check at dial time, on the
// resolved address, stops them. Whatever form is used, nothing may reach
// the server.
func TestStrictTransportRefusesNonPublicDestinations(t *testing.T) {
	port, hits := loopbackServer(t)
	rt := (egress.Policy{}).Transport()

	// mustBeNotPublic marks the forms that resolve the same way on every
	// platform, so the refusal can be attributed to the policy. The
	// numeric spellings are resolved by some resolvers (to 127.0.0.1) and
	// rejected as unknown hosts by others; either way nothing may arrive.
	cases := []struct {
		name, host      string
		mustBeNotPublic bool
	}{
		{"hostname resolving to loopback", "localhost", true},
		{"loopback literal", "127.0.0.1", true},
		{"IPv4-mapped loopback literal", "[::ffff:127.0.0.1]", true},
		{"decimal integer", "2130706433", false},
		{"hex octet", "0x7f.0.0.1", false},
		{"short form", "127.1", false},
		{"link-local v6 with zone", "[fe80::1%25lo0]", false},
		{"CGNAT", "100.64.0.1", true},
		{"NAT64 of loopback", "[64:ff9b::7f00:1]", true},
		{"metadata address", "169.254.169.254", true},
		{"private", "10.0.0.1", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := get(t, rt, "http://"+tc.host+":"+port+"/")
			if err == nil {
				_ = resp.Body.Close()
				t.Fatalf("request to %s went through with status %d", tc.host, resp.StatusCode)
			}
			if tc.mustBeNotPublic && !errors.Is(err, egress.ErrNotPublic) {
				t.Errorf("request to %s failed with %v, want ErrNotPublic", tc.host, err)
			}
		})
	}
	if n := hits.Load(); n != 0 {
		t.Errorf("%d requests reached the loopback server through the strict transport", n)
	}
}

func TestInsecureTransportAllowsLoopback(t *testing.T) {
	port, hits := loopbackServer(t)
	rt := (egress.Policy{AllowInsecure: true}).Transport()

	for _, host := range []string{"127.0.0.1", "localhost"} {
		resp, err := get(t, rt, "http://"+host+":"+port+"/")
		if err != nil {
			t.Fatalf("request to %s: %v", host, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("request to %s: status %d", host, resp.StatusCode)
		}
	}
	if n := hits.Load(); n != 2 {
		t.Errorf("%d requests reached the server, want 2", n)
	}
}

// A proxy from the environment would be dialed instead of the destination,
// and the destination resolved by the proxy: the dial-time check would never
// see it. The strict transport therefore ignores proxy settings.
func TestStrictTransportIgnoresProxyFromEnvironment(t *testing.T) {
	st, ok := (egress.Policy{}).Transport().(*http.Transport)
	if !ok {
		t.Fatal("Transport is not an *http.Transport")
	}
	if st.Proxy != nil {
		t.Error("the strict transport has a proxy function")
	}
	it, _ := (egress.Policy{AllowInsecure: true}).Transport().(*http.Transport)
	if it == nil || it.Proxy == nil {
		t.Error("the insecure transport does not honour proxy settings")
	}
}
