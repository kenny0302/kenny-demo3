// Package httpsig implements the HTTP Signatures variant used by Mastodon
// and the wider Fediverse — cavage draft-12, rsa-sha256, with SHA-256
// Digest header on bodies.
//
// References:
//   - https://docs.joinmastodon.org/spec/security/
//   - https://datatracker.ietf.org/doc/html/draft-cavage-http-signatures-12
//
// Scope:
//
//	Sign: outbound POSTs (Activity delivery). It can sign a bodiless
//	request as well, but Plaza does not sign its fetches of remote actor
//	documents.
//	Verify: inbound POSTs to /inbox. The caller supplies a function that
//	returns the signer's public key (PEM) for the signature's keyId.
package httpsig

import (
	"bytes"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

// Accepted RSA key sizes, in bits of modulus.
//
// The key comes from whoever sends the request, and the cost of verifying
// grows with its size: a megabit modulus keeps one CPU busy for seconds per
// request. 8192 bits is beyond anything a Fediverse server generates (2048
// and 4096 are what is in use). Below 2048 bits RSA is no longer considered
// secure, and no current implementation issues such keys.
const (
	MinKeyBits = 2048
	MaxKeyBits = 8192
)

// Standard headers signed for inbox POSTs.
var defaultSignedHeaders = []string{"(request-target)", "host", "date", "digest"}

// Sign mutates req in-place by adding Date, Digest (if body present), and
// Signature headers. PrivateKey must be a *rsa.PrivateKey.
func Sign(req *http.Request, keyID string, priv *rsa.PrivateKey, body []byte) error {
	if req.Header.Get("Date") == "" {
		req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	}
	if len(body) > 0 && req.Header.Get("Digest") == "" {
		sum := sha256.Sum256(body)
		req.Header.Set("Digest", "SHA-256="+base64.StdEncoding.EncodeToString(sum[:]))
	}
	headers := defaultSignedHeaders
	if len(body) == 0 {
		headers = []string{"(request-target)", "host", "date"}
	}

	signingStr, err := buildSigningString(req, headers)
	if err != nil {
		return err
	}
	hashed := sha256.Sum256([]byte(signingStr))
	sig, err := rsa.SignPKCS1v15(nil, priv, crypto.SHA256, hashed[:])
	if err != nil {
		return fmt.Errorf("sign: %w", err)
	}

	req.Header.Set("Signature", fmt.Sprintf(
		`keyId="%s",algorithm="rsa-sha256",headers="%s",signature="%s"`,
		keyID,
		strings.Join(headers, " "),
		base64.StdEncoding.EncodeToString(sig),
	))
	return nil
}

// VerifyOptions tunes the strictness of Verify.
type VerifyOptions struct {
	// MaxClockSkew is the symmetric tolerance allowed on the Date header.
	// Defaults to 12 hours (matches Mastodon).
	MaxClockSkew time.Duration

	// RequireDigest demands a signed, matching Digest header even when the
	// body is empty. A non-empty body always needs one.
	RequireDigest bool

	// Now is the clock the Date header is checked against. Defaults to
	// time.Now.
	Now func() time.Time

	// Hosts, when not empty, are the names this server is addressed by: the
	// request's Host must be one of them (compared without regard to case).
	// The signature covers the Host header, but a signature made for
	// another server's inbox is a perfectly valid signature; only this
	// check stops it from being replayed here.
	Hosts []string
}

// Verify returns nil if the request carries a valid HTTP Signature that
// covers the request itself. body is the request body as the caller read it
// (nil or empty for none); Verify never reads req.Body.
//
// A signature only protects the headers it lists, so Verify insists on the
// set that pins down what was sent, to whom and when:
//
//   - (request-target) and host: otherwise the signature could be replayed
//     against another path. Signing host ties the request to a server only
//     if that server checks the Host is its own: set VerifyOptions.Hosts;
//   - date, present and within MaxClockSkew: otherwise a captured request
//     could be replayed forever;
//   - digest, present and matching body, whenever there is a body or
//     RequireDigest is set: otherwise the body could be swapped.
//
// resolve returns the PEM public key for the signature's keyId. It is called
// at most once, and only after every check that does not need the key. The
// key must be an RSA key of MinKeyBits to MaxKeyBits.
func Verify(req *http.Request, body []byte, resolve func(keyID string) (string, error), opts VerifyOptions) error {
	if opts.MaxClockSkew == 0 {
		opts.MaxClockSkew = 12 * time.Hour
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}

	sigHeader := req.Header.Get("Signature")
	if sigHeader == "" {
		return errors.New("missing Signature header")
	}
	params, err := parseSignatureHeader(sigHeader)
	if err != nil {
		return fmt.Errorf("parse Signature: %w", err)
	}
	keyID := params["keyId"]
	alg := params["algorithm"]
	headers := strings.Fields(strings.ToLower(params["headers"]))
	sigB64 := params["signature"]
	if keyID == "" || alg == "" || len(headers) == 0 || sigB64 == "" {
		return errors.New("Signature header missing fields")
	}
	if alg != "rsa-sha256" && alg != "hs2019" {
		return fmt.Errorf("unsupported algorithm %q", alg)
	}

	if len(opts.Hosts) > 0 && !slices.ContainsFunc(opts.Hosts, func(h string) bool {
		return strings.EqualFold(h, requestHost(req))
	}) {
		return fmt.Errorf("request is addressed to host %q, not to this server", requestHost(req))
	}

	required := []string{"(request-target)", "host", "date"}
	needDigest := opts.RequireDigest || len(body) > 0
	if needDigest {
		required = append(required, "digest")
	}
	for _, h := range required {
		if !slices.Contains(headers, h) {
			return fmt.Errorf("signature does not cover %q", h)
		}
	}

	d := req.Header.Get("Date")
	if d == "" {
		return errors.New("missing Date header")
	}
	t, err := http.ParseTime(d)
	if err != nil {
		return fmt.Errorf("parse Date: %w", err)
	}
	if delta := opts.Now().Sub(t); delta > opts.MaxClockSkew || delta < -opts.MaxClockSkew {
		return fmt.Errorf("Date out of window: %v", delta)
	}

	if needDigest {
		if err := verifyDigest(req.Header.Get("Digest"), body); err != nil {
			return err
		}
	}

	signingStr, err := buildSigningString(req, headers)
	if err != nil {
		return err
	}
	// A signature is as long as its key's modulus, so one longer than the
	// largest key we accept cannot verify. Checked on the encoded form:
	// nothing that large is even decoded, let alone has a key fetched for it.
	if base64.StdEncoding.DecodedLen(len(sigB64)) > MaxKeyBits/8+2 {
		return errors.New("signature longer than any accepted key")
	}
	sig, err := base64.StdEncoding.DecodeString(sigB64)
	if err != nil {
		return fmt.Errorf("decode signature: %w", err)
	}

	pubPEM, err := resolve(keyID)
	if err != nil {
		return fmt.Errorf("resolve key: %w", err)
	}
	pub, err := ParsePublicKey(pubPEM)
	if err != nil {
		return fmt.Errorf("parse pub key: %w", err)
	}
	if len(sig) != pub.Size() {
		return fmt.Errorf("signature is %d bytes, key modulus is %d", len(sig), pub.Size())
	}
	hashed := sha256.Sum256([]byte(signingStr))
	if err := rsa.VerifyPKCS1v15(pub, crypto.SHA256, hashed[:], sig); err != nil {
		return fmt.Errorf("signature mismatch: %w", err)
	}
	return nil
}

// ParsePrivateKey reads a PEM-encoded RSA private key (PKCS#1 or PKCS#8).
func ParsePrivateKey(pemStr string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(pemStr))
	if block == nil {
		return nil, errors.New("invalid PEM")
	}
	if k, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return k, nil
	}
	if k, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		rk, ok := k.(*rsa.PrivateKey)
		if !ok {
			return nil, errors.New("not RSA")
		}
		return rk, nil
	}
	return nil, errors.New("unknown private key format")
}

// ParsePublicKey reads a PEM-encoded RSA public key (PKIX or PKCS#1) and
// refuses one whose modulus is outside MinKeyBits..MaxKeyBits. Use it to
// vet a key before storing it, so that a key Verify would refuse is never
// cached.
func ParsePublicKey(pemStr string) (*rsa.PublicKey, error) {
	block, _ := pem.Decode([]byte(pemStr))
	if block == nil {
		return nil, errors.New("invalid PEM")
	}
	var key *rsa.PublicKey
	if k, err := x509.ParsePKIXPublicKey(block.Bytes); err == nil {
		rk, ok := k.(*rsa.PublicKey)
		if !ok {
			return nil, errors.New("not RSA")
		}
		key = rk
	} else if k, err := x509.ParsePKCS1PublicKey(block.Bytes); err == nil {
		key = k
	} else {
		return nil, errors.New("unknown public key format")
	}
	if bits := key.N.BitLen(); bits < MinKeyBits || bits > MaxKeyBits {
		return nil, fmt.Errorf("RSA key of %d bits; accepted are %d to %d", bits, MinKeyBits, MaxKeyBits)
	}
	return key, nil
}

func buildSigningString(req *http.Request, headers []string) (string, error) {
	var lines []string
	for _, h := range headers {
		switch h {
		case "(request-target)":
			lines = append(lines, fmt.Sprintf("(request-target): %s %s",
				strings.ToLower(req.Method), req.URL.RequestURI()))
		case "host":
			lines = append(lines, "host: "+requestHost(req))
		default:
			v := req.Header.Get(http.CanonicalHeaderKey(h))
			if v == "" {
				return "", fmt.Errorf("missing header %q in signing string", h)
			}
			lines = append(lines, fmt.Sprintf("%s: %s", h, v))
		}
	}
	return strings.Join(lines, "\n"), nil
}

// requestHost is the Host the request was sent to: req.Host on a server,
// the URL's host on a client request that does not override it.
func requestHost(req *http.Request) string {
	if req.Host != "" {
		return req.Host
	}
	return req.URL.Host
}

func verifyDigest(digestHeader string, body []byte) error {
	if digestHeader == "" {
		return errors.New("missing Digest")
	}
	// Format: SHA-256=base64(sha256(body)). Multiple entries comma-separated.
	for _, part := range strings.Split(digestHeader, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		if !strings.EqualFold(k, "SHA-256") {
			continue
		}
		want, err := base64.StdEncoding.DecodeString(v)
		if err != nil {
			return fmt.Errorf("decode digest: %w", err)
		}
		got := sha256.Sum256(body)
		if !bytes.Equal(got[:], want) {
			return errors.New("digest mismatch")
		}
		return nil
	}
	return errors.New("no SHA-256 digest")
}

func parseSignatureHeader(s string) (map[string]string, error) {
	out := make(map[string]string)
	// Simple state machine: key=value,key="value with spaces",...
	for len(s) > 0 {
		s = strings.TrimLeft(s, " ,")
		eq := strings.Index(s, "=")
		if eq < 0 {
			break
		}
		key := strings.TrimSpace(s[:eq])
		s = s[eq+1:]
		var val string
		if strings.HasPrefix(s, `"`) {
			end := strings.Index(s[1:], `"`)
			if end < 0 {
				return nil, errors.New("unterminated quoted value")
			}
			val = s[1 : 1+end]
			s = s[end+2:]
		} else {
			comma := strings.Index(s, ",")
			if comma < 0 {
				val = strings.TrimSpace(s)
				s = ""
			} else {
				val = strings.TrimSpace(s[:comma])
				s = s[comma:]
			}
		}
		out[key] = val
	}
	if _, ok := out["keyId"]; !ok {
		return nil, errors.New("keyId required")
	}
	return out, nil
}
