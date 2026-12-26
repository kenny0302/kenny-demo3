// Package egress decides where federation-svc may connect to on a
// stranger's say-so. Every outbound request it makes goes to a URL chosen by
// a remote server (a key id to fetch, an inbox to deliver to), so without a
// rule here anyone on the Fediverse could aim our requests at our own
// network: the cloud metadata address, a database, another pod.
//
// The rule is one Policy with two halves:
//
//   - CheckURL screens a URL before it is fetched, stored or queued. It is
//     cheap and gives early, clear rejections, but it only sees the URL.
//   - Transport is the http.RoundTripper for every outbound request. Its
//     dialer checks the address actually being connected to, after DNS
//     resolution, so a hostname that resolves to a private address and
//     numeric spellings of one are caught where CheckURL cannot see them.
//
// The fetcher and the delivery worker share both.
package egress

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"syscall"
	"time"
)

// MaxURLBytes is the longest remote URL we fetch, store or deliver to. It
// keeps remote-chosen strings inside what a btree index row can hold
// (federation_deliveries is unique on activity id + target inbox).
const MaxURLBytes = 2048

// ErrNotPublic is the reason a destination was refused: it is not an
// address on the public Internet.
var ErrNotPublic = errors.New("not a public address")

// Policy is the egress rule. The zero value is the strict production rule.
type Policy struct {
	// AllowInsecure turns the rule off: plain http is allowed and so is
	// every destination address. It exists for local dev and tests, where
	// the "remote" server is on localhost; never set it in production.
	AllowInsecure bool
}

// CheckURL reports why raw must not be used as a remote URL, or nil.
//
// Always: an absolute http(s) URL with a host, at most MaxURLBytes long,
// without credentials. Unless AllowInsecure: https only, and the host is
// neither "localhost" nor an IP literal that is not public. A hostname is
// not resolved here; Transport checks what it resolves to.
func (p Policy) CheckURL(raw string) error {
	if len(raw) > MaxURLBytes {
		return fmt.Errorf("URL longer than %d bytes", MaxURLBytes)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("not a URL: %w", err)
	}
	if u.Scheme != "https" && u.Scheme != "http" {
		return fmt.Errorf("refusing %q: not an http(s) URL", u.Redacted())
	}
	host := u.Hostname()
	if host == "" {
		return fmt.Errorf("refusing %q: no host", u.Redacted())
	}
	if u.User != nil {
		return fmt.Errorf("refusing %q: carries credentials", u.Redacted())
	}
	if p.AllowInsecure {
		return nil
	}
	if u.Scheme != "https" {
		return fmt.Errorf("refusing %q: not https", u.Redacted())
	}
	if name := strings.TrimSuffix(strings.ToLower(host), "."); name == "localhost" || strings.HasSuffix(name, ".localhost") {
		return fmt.Errorf("refusing %q: %w", u.Redacted(), ErrNotPublic)
	}
	if addr, err := netip.ParseAddr(host); err == nil && !Public(addr) {
		return fmt.Errorf("refusing %q: %w", u.Redacted(), ErrNotPublic)
	}
	return nil
}

// Transport returns the http.RoundTripper for outbound requests under this
// policy.
//
// Strict: every connection is checked at dial time, after DNS resolution,
// and refused with ErrNotPublic unless Public holds for the address. Proxy
// settings from the environment are ignored, on purpose: through a proxy the
// dialer connects to the proxy, the destination is resolved by the proxy,
// and the check would be looking at the wrong address. A deployment that
// must send federation traffic through a proxy has to enforce this rule in
// the proxy.
//
// AllowInsecure: no check, and HTTP(S)_PROXY is honoured as usual.
func (p Policy) Transport() http.RoundTripper {
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	t := &http.Transport{
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	if p.AllowInsecure {
		t.Proxy = http.ProxyFromEnvironment
	} else {
		dialer.Control = refuseNotPublic
	}
	t.DialContext = dialer.DialContext
	return t
}

// refuseNotPublic is the dialer's Control hook. address is the literal
// ip:port about to be connected to, whatever the URL's host looked like.
func refuseNotPublic(_, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return fmt.Errorf("refusing to connect to %q: %w", address, err)
	}
	if !Public(ap.Addr()) {
		return fmt.Errorf("refusing to connect to %s: %w", ap.Addr(), ErrNotPublic)
	}
	return nil
}

// notPublic lists the ranges Public refuses beyond what net/netip already
// classifies (loopback, RFC 1918 and unique-local, link-local, multicast,
// unspecified).
var notPublic = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),     // "this network"
	netip.MustParsePrefix("100.64.0.0/10"), // carrier-grade NAT
	netip.MustParsePrefix("192.0.0.0/24"),  // IETF protocol assignments
	netip.MustParsePrefix("198.18.0.0/15"), // benchmarking
	netip.MustParsePrefix("240.0.0.0/4"),   // reserved, and 255.255.255.255 broadcast
	netip.MustParsePrefix("64:ff9b::/96"),  // NAT64: an IPv4 address in IPv6 clothing
}

// Public reports whether addr is an address on the public Internet, the only
// kind a remote server can legitimately ask us to connect to. An IPv4-mapped
// IPv6 address is judged as the IPv4 address it carries.
func Public(addr netip.Addr) bool {
	addr = addr.Unmap().WithZone("")
	if !addr.IsValid() || addr.IsUnspecified() || addr.IsLoopback() || addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() || addr.IsMulticast() {
		return false
	}
	for _, p := range notPublic {
		if p.Contains(addr) {
			return false
		}
	}
	return true
}
