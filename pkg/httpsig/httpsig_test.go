package httpsig

import (
	"bytes"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func mustGenKeys(t *testing.T) (*rsa.PrivateKey, string) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pubDER, _ := x509.MarshalPKIXPublicKey(&priv.PublicKey)
	pubPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER})
	return priv, string(pubPEM)
}

func TestSignAndVerifyRoundTripPOST(t *testing.T) {
	priv, pubPEM := mustGenKeys(t)
	body := []byte(`{"type":"Create"}`)
	req := httptest.NewRequest(http.MethodPost, "http://example.com/inbox", bytes.NewReader(body))
	req.Host = "example.com"

	if err := Sign(req, "https://example.com/users/alice#main-key", priv, body); err != nil {
		t.Fatalf("sign: %v", err)
	}
	if req.Header.Get("Signature") == "" {
		t.Fatal("signature not set")
	}
	if req.Header.Get("Digest") == "" {
		t.Fatal("digest not set")
	}

	err := Verify(req, body, func(keyID string) (string, error) {
		if keyID == "" {
			t.Fatal("empty keyID")
		}
		return pubPEM, nil
	}, VerifyOptions{RequireDigest: true})
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
}

func TestVerifyDigestMismatch(t *testing.T) {
	priv, pubPEM := mustGenKeys(t)
	body := []byte(`{"type":"Create"}`)
	req := httptest.NewRequest(http.MethodPost, "http://example.com/inbox", bytes.NewReader(body))
	req.Host = "example.com"
	if err := Sign(req, "k1", priv, body); err != nil {
		t.Fatal(err)
	}
	// Tamper with body after signing.
	tampered := []byte(`{"type":"Delete"}`)
	err := Verify(req, tampered, func(_ string) (string, error) { return pubPEM, nil }, VerifyOptions{RequireDigest: true})
	if err == nil {
		t.Fatal("expected digest mismatch")
	}
}

func TestVerifyGET(t *testing.T) {
	priv, pubPEM := mustGenKeys(t)
	req := httptest.NewRequest(http.MethodGet, "http://example.com/users/alice", nil)
	req.Host = "example.com"
	if err := Sign(req, "k1", priv, nil); err != nil {
		t.Fatal(err)
	}
	err := Verify(req, nil, func(_ string) (string, error) { return pubPEM, nil }, VerifyOptions{})
	if err != nil {
		t.Fatalf("verify GET: %v", err)
	}
}

// signWith signs req over exactly the listed headers, bypassing Sign's fixed
// header set, so tests can build signatures that cover too little.
func signWith(t *testing.T, req *http.Request, priv *rsa.PrivateKey, headers ...string) {
	t.Helper()
	signAs(t, req, priv, "rsa-sha256", headers...)
}

// signAs is signWith with the algorithm the Signature header declares. The
// signature itself is always RSA PKCS#1 v1.5 over SHA-256.
func signAs(t *testing.T, req *http.Request, priv *rsa.PrivateKey, algorithm string, headers ...string) {
	t.Helper()
	signingStr, err := buildSigningString(req, headers)
	if err != nil {
		t.Fatal(err)
	}
	hashed := sha256.Sum256([]byte(signingStr))
	sig, err := rsa.SignPKCS1v15(nil, priv, crypto.SHA256, hashed[:])
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Signature", fmt.Sprintf(`keyId="k1",algorithm="%s",headers="%s",signature="%s"`,
		algorithm, strings.Join(headers, " "), base64.StdEncoding.EncodeToString(sig)))
}

func digestOf(body []byte) string {
	sum := sha256.Sum256(body)
	return "SHA-256=" + base64.StdEncoding.EncodeToString(sum[:])
}

// A signature protects only the headers it lists. Each case signs a request
// correctly but leaves one required header out of the signed set; all of
// them verified before the minimum set was enforced.
func TestVerifyRejectsSignatureNotCoveringRequiredHeaders(t *testing.T) {
	priv, pubPEM := mustGenKeys(t)
	resolve := func(string) (string, error) { return pubPEM, nil }
	body := []byte(`{"type":"Create"}`)

	cases := []struct {
		name    string
		headers []string
	}{
		{"only date", []string{"date"}},
		{"no request-target", []string{"host", "date", "digest"}},
		{"no host", []string{"(request-target)", "date", "digest"}},
		{"no date", []string{"(request-target)", "host", "digest"}},
		{"no digest", []string{"(request-target)", "host", "date"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://example.com/inbox", bytes.NewReader(body))
			req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
			req.Header.Set("Digest", digestOf(body))
			signWith(t, req, priv, tc.headers...)

			err := Verify(req, body, resolve, VerifyOptions{RequireDigest: true})
			if err == nil {
				t.Fatalf("signature covering only %v verified", tc.headers)
			}
		})
	}
}

// The attack the minimum header set exists to stop: a signature that names
// only "date" is lifted onto a different path with a different body.
func TestVerifyRejectsPathAndBodySwap(t *testing.T) {
	priv, pubPEM := mustGenKeys(t)
	date := time.Now().UTC().Format(http.TimeFormat)

	orig := httptest.NewRequest(http.MethodPost, "http://example.com/users/alice/inbox", nil)
	orig.Header.Set("Date", date)
	signWith(t, orig, priv, "date")

	forged := []byte(`{"type":"Delete"}`)
	req := httptest.NewRequest(http.MethodPost, "http://example.com/inbox", bytes.NewReader(forged))
	req.Header.Set("Date", date)
	req.Header.Set("Digest", digestOf(forged))
	req.Header.Set("Signature", orig.Header.Get("Signature"))

	err := Verify(req, forged, func(string) (string, error) { return pubPEM, nil }, VerifyOptions{})
	if err == nil {
		t.Fatal("signature lifted onto another path and body verified")
	}
}

func TestVerifyDigestIsOptionalOnlyWithoutBody(t *testing.T) {
	priv, pubPEM := mustGenKeys(t)
	resolve := func(string) (string, error) { return pubPEM, nil }
	newGET := func() *http.Request {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/users/alice", nil)
		req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
		signWith(t, req, priv, "(request-target)", "host", "date")
		return req
	}

	if err := Verify(newGET(), nil, resolve, VerifyOptions{}); err != nil {
		t.Fatalf("bodiless request without digest: %v", err)
	}
	if err := Verify(newGET(), nil, resolve, VerifyOptions{RequireDigest: true}); err == nil {
		t.Fatal("RequireDigest accepted a request without a digest")
	}
}

// Without a Date there is nothing to bound a replay with. A signature that
// neither lists date nor comes with a Date header used to verify.
func TestVerifyRequiresDate(t *testing.T) {
	priv, pubPEM := mustGenKeys(t)
	resolve := func(string) (string, error) { return pubPEM, nil }

	t.Run("no Date header and date not signed", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/users/alice", nil)
		signWith(t, req, priv, "(request-target)", "host")
		if err := Verify(req, nil, resolve, VerifyOptions{}); err == nil {
			t.Fatal("request without any date verified")
		}
	})
	t.Run("Date header stripped in transit", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/users/alice", nil)
		if err := Sign(req, "k1", priv, nil); err != nil {
			t.Fatal(err)
		}
		req.Header.Del("Date")
		if err := Verify(req, nil, resolve, VerifyOptions{}); err == nil {
			t.Fatal("request without a Date header verified")
		}
	})
}

func TestVerifyDateWindow(t *testing.T) {
	priv, pubPEM := mustGenKeys(t)
	resolve := func(string) (string, error) { return pubPEM, nil }
	signedAt := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name   string
		now    time.Time
		wantOK bool
	}{
		{"same instant", signedAt, true},
		{"inside window, receiver ahead", signedAt.Add(59 * time.Minute), true},
		{"inside window, receiver behind", signedAt.Add(-59 * time.Minute), true},
		{"replayed after the window", signedAt.Add(61 * time.Minute), false},
		{"dated too far in the future", signedAt.Add(-61 * time.Minute), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "http://example.com/users/alice", nil)
			req.Header.Set("Date", signedAt.Format(http.TimeFormat))
			if err := Sign(req, "k1", priv, nil); err != nil {
				t.Fatal(err)
			}
			err := Verify(req, nil, resolve, VerifyOptions{
				MaxClockSkew: time.Hour,
				Now:          func() time.Time { return tc.now },
			})
			if (err == nil) != tc.wantOK {
				t.Fatalf("now=%v: err=%v, want ok=%v", tc.now, err, tc.wantOK)
			}
		})
	}
}

// The key lookup may cost a network fetch, so a request that can be rejected
// without the key must not trigger it.
func TestVerifyDoesNotResolveKeyForUnverifiableRequest(t *testing.T) {
	priv, _ := mustGenKeys(t)
	req := httptest.NewRequest(http.MethodGet, "http://example.com/users/alice", nil)
	req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	signWith(t, req, priv, "date")

	err := Verify(req, nil, func(string) (string, error) {
		t.Fatal("key resolved for a signature that covers too little")
		return "", nil
	}, VerifyOptions{})
	if err == nil {
		t.Fatal("expected rejection")
	}
}

// pemOf encodes a public key the way an actor document carries it.
func pemOf(t *testing.T, pub *rsa.PublicKey) string {
	t.Helper()
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
}

// modulusOf returns an RSA "public key" whose modulus has exactly bits bits.
// It is not a usable key (nobody knows its factors), but it is what an
// attacker would publish: only its size matters to the size check.
func modulusOf(bits int) *rsa.PublicKey {
	n := new(big.Int).Lsh(big.NewInt(1), uint(bits-1))
	n.SetBit(n, 0, 1)
	return &rsa.PublicKey{N: n, E: 65537}
}

// The public key is chosen by the sender, and verifying costs more the
// larger it is: a megabit modulus kept one request busy for about 15 s.
func TestParsePublicKeyAcceptsOnlySaneKeySizes(t *testing.T) {
	cases := []struct {
		bits   int
		wantOK bool
	}{
		{1024, false},
		{2047, false},
		{2048, true},
		{4096, true},
		{8192, true},
		{8193, false},
		{16384, false},
		{1 << 20, false},
	}
	for _, tc := range cases {
		_, err := ParsePublicKey(pemOf(t, modulusOf(tc.bits)))
		if (err == nil) != tc.wantOK {
			t.Errorf("ParsePublicKey(%d-bit key) = %v, want accepted=%v", tc.bits, err, tc.wantOK)
		}
	}
	for name, in := range map[string]string{
		"empty":   "",
		"not PEM": "ssh-rsa AAAA",
		"garbage": "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n",
	} {
		if _, err := ParsePublicKey(in); err == nil {
			t.Errorf("ParsePublicKey(%s) returned a key", name)
		}
	}
}

// Verify applies the same size rule to the key the resolver hands it: a
// correct signature by a key that is too small does not verify.
func TestVerifyRejectsSignatureByUndersizedKey(t *testing.T) {
	weak, err := rsa.GenerateKey(rand.Reader, 1024)
	if err != nil {
		t.Skipf("cannot generate a 1024-bit key on this toolchain: %v", err)
	}
	body := []byte(`{"type":"Create"}`)
	req := httptest.NewRequest(http.MethodPost, "http://example.com/inbox", bytes.NewReader(body))
	if err := Sign(req, "k1", weak, body); err != nil {
		t.Fatal(err)
	}

	err = Verify(req, body, func(string) (string, error) { return pemOf(t, &weak.PublicKey), nil },
		VerifyOptions{RequireDigest: true})
	if err == nil {
		t.Fatal("a signature by a 1024-bit key verified")
	}
}

// A signature longer than the largest accepted key cannot verify, so it is
// refused before the key is resolved (which may cost a fetch) and before any
// arithmetic on it.
func TestVerifyRejectsOversizedSignatureBeforeResolvingKey(t *testing.T) {
	_, pubPEM := mustGenKeys(t)
	sign := func(sigBytes int) *http.Request {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/users/alice", nil)
		req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
		req.Header.Set("Signature", fmt.Sprintf(
			`keyId="k1",algorithm="rsa-sha256",headers="(request-target) host date",signature="%s"`,
			base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x42}, sigBytes))))
		return req
	}

	resolved := false
	err := Verify(sign(MaxKeyBits/8+3), nil, func(string) (string, error) {
		resolved = true
		return pubPEM, nil
	}, VerifyOptions{})
	if err == nil {
		t.Fatal("an oversized signature verified")
	}
	if resolved {
		t.Error("the key was resolved for a signature too long to verify")
	}

	// A signature of the wrong length for the key at hand is refused too.
	for _, n := range []int{255, 257, 512, MaxKeyBits / 8} {
		if err := Verify(sign(n), nil, func(string) (string, error) { return pubPEM, nil }, VerifyOptions{}); err == nil {
			t.Errorf("a %d-byte signature verified against a 2048-bit key", n)
		}
	}
}

// Signing the Host header does not tie a request to this server: a request
// signed for another server's /inbox is validly signed. Only comparing the
// Host with our own names stops it from being replayed here.
func TestVerifyRejectsRequestAddressedToAnotherHost(t *testing.T) {
	priv, pubPEM := mustGenKeys(t)
	resolve := func(string) (string, error) { return pubPEM, nil }
	body := []byte(`{"type":"Create"}`)
	ours := []string{"plaza.example", "plaza.example:443"}
	signedFor := func(host string) *http.Request {
		req := httptest.NewRequest(http.MethodPost, "http://"+host+"/inbox", bytes.NewReader(body))
		if err := Sign(req, "k1", priv, body); err != nil {
			t.Fatal(err)
		}
		return req
	}

	for _, host := range []string{"plaza.example", "PLAZA.Example", "plaza.example:443"} {
		if err := Verify(signedFor(host), body, resolve, VerifyOptions{RequireDigest: true, Hosts: ours}); err != nil {
			t.Errorf("request for %q rejected: %v", host, err)
		}
	}
	for _, host := range []string{"other.example", "plaza.example:8443", "plaza.example.other.example", "example"} {
		if err := Verify(signedFor(host), body, resolve, VerifyOptions{RequireDigest: true, Hosts: ours}); err == nil {
			t.Errorf("request signed for %q verified on a server known as %v", host, ours)
		}
	}
	// Without Hosts the caller has not said who it is, and the check is off.
	if err := Verify(signedFor("other.example"), body, resolve, VerifyOptions{RequireDigest: true}); err != nil {
		t.Errorf("without Hosts: %v", err)
	}
}

// Only rsa-sha256, and hs2019 (which Fediverse servers use to mean the
// same), are verified. A signature declaring anything else is refused, not
// quietly verified as RSA-SHA256.
func TestVerifyRejectsUnsupportedAlgorithm(t *testing.T) {
	priv, pubPEM := mustGenKeys(t)
	resolve := func(string) (string, error) { return pubPEM, nil }
	cases := map[string]bool{
		"rsa-sha256":   true,
		"hs2019":       true,
		"rsa-sha512":   false,
		"rsa-sha1":     false,
		"hmac-sha256":  false,
		"ed25519":      false,
		"RSA-SHA256":   false,
		"rsa-sha256 x": false,
	}
	for algorithm, wantOK := range cases {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/users/alice", nil)
		req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
		signAs(t, req, priv, algorithm, "(request-target)", "host", "date")

		if err := Verify(req, nil, resolve, VerifyOptions{}); (err == nil) != wantOK {
			t.Errorf("algorithm %q: err = %v, want accepted=%v", algorithm, err, wantOK)
		}
	}
}
