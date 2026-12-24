package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const testSecret = "0123456789abcdef0123456789abcdef" // 32 bytes

func getenv(name string) string {
	if name == "TEST_SECRET" {
		return testSecret
	}
	return ""
}

func hs256Config() Config {
	return Config{JWT: JWTConfig{HS256SecretEnv: "TEST_SECRET"}}
}

func newAuth(t *testing.T, cfg Config) *Authenticator {
	t.Helper()
	a, err := New(t.Context(), cfg, getenv, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

// sign returns a token with claims, signed with method and key, with key ID
// kid if not empty.
func sign(t *testing.T, method jwt.SigningMethod, key any, kid string, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(method, claims)
	if kid != "" {
		tok.Header["kid"] = kid
	}
	s, err := tok.SignedString(key)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	return s
}

// valid returns claims for alice that expire in an hour.
func valid() jwt.MapClaims {
	return jwt.MapClaims{"sub": "alice", "exp": time.Now().Add(time.Hour).Unix()}
}

func bearer(token string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/events", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	return r
}

func withCookie(name, token string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/events", nil)
	r.AddCookie(&http.Cookie{Name: name, Value: token})
	return r
}

func TestHS256(t *testing.T) {
	t.Parallel()

	a := newAuth(t, hs256Config())
	exp := time.Now().Add(time.Hour).Truncate(time.Second)
	tok := sign(t, jwt.SigningMethodHS256, []byte(testSecret), "", jwt.MapClaims{
		"sub": "alice", "stores": []any{1, 2}, "exp": exp.Unix(),
	})

	for name, r := range map[string]*http.Request{
		"header":    bearer(tok),
		"cookie":    withCookie(DefaultCookie, tok),
		"lowercase": func() *http.Request { r := bearer(tok); r.Header.Set("Authorization", "bearer "+tok); return r }(),
		"header first": func() *http.Request {
			r := bearer(tok)
			r.AddCookie(&http.Cookie{Name: DefaultCookie, Value: "junk"})
			return r
		}(),
		"padded payload": func() *http.Request { r := bearer(tok); r.Header.Set("Authorization", "Bearer  "+tok+" "); return r }(),
	} {
		claims, gotExp, err := a.Authenticate(r)
		if err != nil {
			t.Errorf("%s: Authenticate: %v", name, err)
			continue
		}
		// Accepted until exp plus the leeway, and so valid as long.
		if want := exp.Add(leeway); claims["sub"] != "alice" || !gotExp.Equal(want) {
			t.Errorf("%s: claims %v, expiry %v; want sub alice, expiry %v", name, claims, gotExp, want)
		}
		// Claims are as encoding/json decodes them, which filters expect.
		if stores, _ := claims["stores"].([]any); len(stores) != 2 || stores[0] != float64(1) {
			t.Errorf("%s: stores = %#v, want []any{1.0, 2.0}", name, claims["stores"])
		}
	}
}

func TestCookieName(t *testing.T) {
	t.Parallel()

	cfg := hs256Config()
	cfg.Cookie = "session"
	a := newAuth(t, cfg)
	tok := sign(t, jwt.SigningMethodHS256, []byte(testSecret), "", valid())
	if _, _, err := a.Authenticate(withCookie("session", tok)); err != nil {
		t.Errorf("configured cookie: %v", err)
	}
	if _, _, err := a.Authenticate(withCookie(DefaultCookie, tok)); !errors.Is(err, ErrNoToken) {
		t.Errorf("default cookie: error %v, want ErrNoToken", err)
	}
}

func TestRejectedTokens(t *testing.T) {
	t.Parallel()

	cfg := hs256Config()
	cfg.JWT.Issuer = "https://auth.example.com"
	cfg.JWT.Audience = "pgcurrent"
	a := newAuth(t, cfg)

	good := func() jwt.MapClaims {
		c := valid()
		c["iss"], c["aud"] = "https://auth.example.com", "pgcurrent"
		return c
	}
	with := func(key string, v any) jwt.MapClaims {
		c := good()
		if v == nil {
			delete(c, key)
		} else {
			c[key] = v
		}
		return c
	}
	hs := func(c jwt.MapClaims) string { return sign(t, jwt.SigningMethodHS256, []byte(testSecret), "", c) }
	now := time.Now()

	if _, _, err := a.Authenticate(bearer(hs(good()))); err != nil {
		t.Fatalf("good token: %v", err)
	}
	// Within the leeway for clock differences, and valid for the rest of
	// it: a stream must not be accepted only to end at once.
	if _, until, err := a.Authenticate(bearer(hs(with("exp", now.Add(-10*time.Second).Unix())))); err != nil {
		t.Errorf("token expired 10s ago, within the leeway: %v", err)
	} else if left := time.Until(until); left < 15*time.Second || left > leeway {
		t.Errorf("token expired 10s ago is valid for %v more, want about %v", left, leeway-10*time.Second)
	}

	for _, tc := range []struct {
		name string
		r    *http.Request
		want string // in the error
	}{
		{"no token", httptest.NewRequest(http.MethodGet, "/events", nil), "no token"},
		{"basic auth", func() *http.Request {
			r := httptest.NewRequest(http.MethodGet, "/events", nil)
			r.SetBasicAuth("u", "p")
			return r
		}(), "Bearer"},
		{"empty bearer", bearer(""), "Bearer"},
		{"garbage", bearer("not.a.token"), "invalid token"},
		{"expired", bearer(hs(with("exp", now.Add(-time.Minute).Unix()))), "expired"},
		{"no expiry", bearer(hs(with("exp", nil))), "exp"},
		{"not yet valid", bearer(hs(with("nbf", now.Add(time.Minute).Unix()))), "not valid yet"},
		{"wrong issuer", bearer(hs(with("iss", "https://evil.example.com"))), "issuer"},
		{"no issuer", bearer(hs(with("iss", nil))), "iss"},
		{"wrong audience", bearer(hs(with("aud", "other"))), "audience"},
		{"wrong secret", bearer(sign(t, jwt.SigningMethodHS256, []byte(strings.Repeat("x", 32)), "", good())), "signature is invalid"},
		{"HS512", bearer(sign(t, jwt.SigningMethodHS512, []byte(testSecret), "", good())), "signing method HS512 is invalid"},
		{"alg none", bearer(sign(t, jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, "", good())), "signing method none is invalid"},
	} {
		if _, _, err := a.Authenticate(tc.r); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want one containing %q", tc.name, err, tc.want)
		}
	}
}

func TestNewErrors(t *testing.T) {
	t.Parallel()

	short := func(name string) string { return "short" }
	for _, tc := range []struct {
		name   string
		cfg    Config
		getenv func(string) string
		want   string
	}{
		{"neither", Config{}, getenv, "set either jwks_url or hs256_secret_env"},
		{"both", Config{JWT: JWTConfig{JWKSURL: "https://x", HS256SecretEnv: "TEST_SECRET"}}, getenv, "set either"},
		{"secret not set", Config{JWT: JWTConfig{HS256SecretEnv: "MISSING"}}, getenv, "environment variable MISSING is not set"},
		{"short secret", Config{JWT: JWTConfig{HS256SecretEnv: "S"}}, short, "at least 32 bytes"},
		{"bad cookie name", Config{JWT: JWTConfig{HS256SecretEnv: "TEST_SECRET"}, Cookie: "a b"}, getenv, "invalid cookie name"},
		{"plain http key set", Config{JWT: JWTConfig{JWKSURL: "http://auth.example.com/jwks"}}, getenv, "must be an https URL"},
		{"relative key set", Config{JWT: JWTConfig{JWKSURL: "/jwks"}}, getenv, "must be an https URL"},
	} {
		if _, err := New(t.Context(), tc.cfg, tc.getenv, nil); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want one containing %q", tc.name, err, tc.want)
		}
	}
}

// keyServer serves a key set that tests can change, and counts fetches.
type keyServer struct {
	*httptest.Server
	mu      sync.Mutex
	keys    []map[string]string
	status  int
	fetches atomic.Int32
}

func newKeyServer(t *testing.T, keys ...map[string]string) *keyServer {
	t.Helper()
	ks := &keyServer{keys: keys, status: http.StatusOK}
	ks.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ks.fetches.Add(1)
		ks.mu.Lock()
		defer ks.mu.Unlock()
		w.WriteHeader(ks.status)
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": ks.keys})
	}))
	t.Cleanup(ks.Close)
	return ks
}

func (ks *keyServer) set(status int, keys ...map[string]string) {
	ks.mu.Lock()
	defer ks.mu.Unlock()
	ks.status, ks.keys = status, keys
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

// jwkOf returns pub as a JSON Web Key with ID kid, for algorithm alg if not
// empty.
func jwkOf(t *testing.T, kid, alg string, pub crypto.PublicKey) map[string]string {
	t.Helper()
	k := map[string]string{"kid": kid, "use": "sig"}
	if alg != "" {
		k["alg"] = alg
	}
	switch pub := pub.(type) {
	case *rsa.PublicKey:
		k["kty"], k["n"], k["e"] = "RSA", b64(pub.N.Bytes()), b64(big.NewInt(int64(pub.E)).Bytes())
	case *ecdsa.PublicKey:
		raw, err := pub.Bytes() // 0x04 || x || y
		if err != nil {
			t.Fatal(err)
		}
		size := (len(raw) - 1) / 2
		k["kty"], k["crv"] = "EC", pub.Curve.Params().Name
		k["x"], k["y"] = b64(raw[1:1+size]), b64(raw[1+size:])
	case ed25519.PublicKey:
		k["kty"], k["crv"], k["x"] = "OKP", "Ed25519", b64(pub)
	default:
		t.Fatalf("unsupported key %T", pub)
	}
	return k
}

var (
	keysOnce sync.Once
	rsaKey   *rsa.PrivateKey
	ecKey    *ecdsa.PrivateKey
	edKey    ed25519.PrivateKey
)

// testKeys returns keys of each type, generated once: RSA keys are slow
// to generate.
func testKeys(t *testing.T) (*rsa.PrivateKey, *ecdsa.PrivateKey, ed25519.PrivateKey) {
	t.Helper()
	keysOnce.Do(func() {
		var err error
		if rsaKey, err = rsa.GenerateKey(rand.Reader, 2048); err != nil {
			panic(err)
		}
		if ecKey, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader); err != nil {
			panic(err)
		}
		if _, edKey, err = ed25519.GenerateKey(rand.Reader); err != nil {
			panic(err)
		}
	})
	return rsaKey, ecKey, edKey
}

func jwksConfig(url string) Config {
	return Config{JWT: JWTConfig{JWKSURL: url}}
}

func TestJWKS(t *testing.T) {
	t.Parallel()

	rk, ek, edk := testKeys(t)
	ks := newKeyServer(t,
		jwkOf(t, "rsa", "", &rk.PublicKey),
		jwkOf(t, "ec", "ES256", &ek.PublicKey),
		jwkOf(t, "ed", "", edk.Public()),
	)
	a := newAuth(t, jwksConfig(ks.URL))

	for _, tc := range []struct {
		name   string
		method jwt.SigningMethod
		key    any
		kid    string
	}{
		{"RS256", jwt.SigningMethodRS256, rk, "rsa"},
		{"PS256", jwt.SigningMethodPS256, rk, "rsa"},
		{"ES256", jwt.SigningMethodES256, ek, "ec"},
		{"EdDSA", jwt.SigningMethodEdDSA, edk, "ed"},
	} {
		if _, _, err := a.Authenticate(bearer(sign(t, tc.method, tc.key, tc.kid, valid()))); err != nil {
			t.Errorf("%s: %v", tc.name, err)
		}
	}

	for _, tc := range []struct {
		name  string
		token string
		want  string
	}{
		// The classic attack: an HMAC token whose secret is the public key.
		{"HS256 with the public key", sign(t, jwt.SigningMethodHS256, rk.N.Bytes(), "rsa", valid()), "signing method HS256 is invalid"},
		{"key for another algorithm", sign(t, jwt.SigningMethodES384, mustECKey(t, elliptic.P384()), "ec", valid()), "is for ES256, not ES384"},
		{"key of another type", sign(t, jwt.SigningMethodRS256, rk, "ed", valid()), "invalid"},
		{"signed by another key", sign(t, jwt.SigningMethodES256, mustECKey(t, elliptic.P256()), "ec", valid()), "invalid"},
		{"no key ID among several keys", sign(t, jwt.SigningMethodRS256, rk, "", valid()), `no key ""`},
	} {
		if _, _, err := a.Authenticate(bearer(tc.token)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want one containing %q", tc.name, err, tc.want)
		}
	}
}

func mustECKey(t *testing.T, c elliptic.Curve) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(c, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestJWKSSingleKeyWithoutID(t *testing.T) {
	t.Parallel()

	_, ek, _ := testKeys(t)
	ks := newKeyServer(t, jwkOf(t, "", "", &ek.PublicKey))
	a := newAuth(t, jwksConfig(ks.URL))
	if _, _, err := a.Authenticate(bearer(sign(t, jwt.SigningMethodES256, ek, "", valid()))); err != nil {
		t.Errorf("token without key ID, set of one key: %v", err)
	}
}

// TestJWKSRotation checks that a token signed with a new key is accepted
// once the provider publishes the key, and that unknown keys cause at most
// one fetch per minRefetch.
func TestJWKSRotation(t *testing.T) {
	t.Parallel()

	rk, ek, _ := testKeys(t)
	ks := newKeyServer(t, jwkOf(t, "old", "", &rk.PublicKey))
	a := newAuth(t, jwksConfig(ks.URL))
	clock := time.Now()
	a.keys.now = func() time.Time { return clock }

	newToken := bearer(sign(t, jwt.SigningMethodES256, ek, "new", valid()))
	ks.set(http.StatusOK, jwkOf(t, "old", "", &rk.PublicKey), jwkOf(t, "new", "", &ek.PublicKey))

	// The startup fetch was just now: too soon to fetch again.
	if _, _, err := a.Authenticate(newToken); err == nil {
		t.Fatal("new key accepted before a fetch was due")
	}
	if got := ks.fetches.Load(); got != 1 {
		t.Fatalf("fetches = %d, want 1: unknown keys must not cause a fetch each", got)
	}

	clock = clock.Add(minRefetch)
	for range 3 {
		if _, _, err := a.Authenticate(newToken); err != nil {
			t.Fatalf("new key after a fetch was due: %v", err)
		}
	}
	if got := ks.fetches.Load(); got != 2 {
		t.Errorf("fetches = %d, want 2", got)
	}
}

// TestJWKSRefresh checks that keys are fetched again after maxKeyAge, that
// a withdrawn key then stops working, and that a failed fetch keeps the
// keys already fetched.
func TestJWKSRefresh(t *testing.T) {
	t.Parallel()

	rk, ek, _ := testKeys(t)
	ks := newKeyServer(t, jwkOf(t, "a", "", &rk.PublicKey), jwkOf(t, "b", "", &ek.PublicKey))
	a := newAuth(t, jwksConfig(ks.URL))
	clock := time.Now()
	a.keys.now = func() time.Time { return clock }
	tokA := bearer(sign(t, jwt.SigningMethodRS256, rk, "a", valid()))
	tokB := bearer(sign(t, jwt.SigningMethodES256, ek, "b", valid()))

	// The provider fails: the keys already fetched stay in use.
	ks.set(http.StatusInternalServerError)
	clock = clock.Add(maxKeyAge)
	if _, _, err := a.Authenticate(tokA); err != nil {
		t.Fatalf("known key while the provider fails: %v", err)
	}

	// The provider withdraws key a.
	ks.set(http.StatusOK, jwkOf(t, "b", "", &ek.PublicKey))
	clock = clock.Add(maxKeyAge)
	if _, _, err := a.Authenticate(tokB); err != nil {
		t.Fatalf("key b: %v", err)
	}
	if _, _, err := a.Authenticate(tokA); err == nil {
		t.Error("withdrawn key a still accepted")
	}
}

func TestJWKSStartupErrors(t *testing.T) {
	t.Parallel()

	ks := newKeyServer(t)
	ks.set(http.StatusNotFound)
	if _, err := New(t.Context(), jwksConfig(ks.URL), getenv, nil); err == nil || !strings.Contains(err.Error(), "404") {
		t.Errorf("unreachable key set: error %v, want the 404", err)
	}

	// Only keys pgcurrent cannot use.
	rk, _, _ := testKeys(t)
	enc := jwkOf(t, "enc", "", &rk.PublicKey)
	enc["use"] = "enc"
	ks.set(http.StatusOK, enc, map[string]string{"kty": "oct", "k": "c2VjcmV0"})
	if _, err := New(t.Context(), jwksConfig(ks.URL), getenv, nil); err == nil || !strings.Contains(err.Error(), "no usable signing keys") {
		t.Errorf("no usable keys: error %v", err)
	}

	big := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"keys":[` + strings.Repeat(" ", maxKeySetSize) + `]}`))
	}))
	defer big.Close()
	if _, err := New(t.Context(), jwksConfig(big.URL), getenv, nil); err == nil || !strings.Contains(err.Error(), "larger than") {
		t.Errorf("oversized key set: error %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := New(ctx, jwksConfig(ks.URL), getenv, nil); err == nil {
		t.Error("canceled context: no error")
	}
}

func TestParseJWK(t *testing.T) {
	t.Parallel()

	rk, ek, edk := testKeys(t)
	small, err := rsa.GenerateKey(rand.Reader, 1024)
	if err != nil {
		t.Fatal(err)
	}
	modify := func(k map[string]string, key, value string) jwk {
		k[key] = value
		b, _ := json.Marshal(k)
		var j jwk
		_ = json.Unmarshal(b, &j)
		return j
	}
	ecJWK := func() map[string]string { return jwkOf(t, "", "", &ek.PublicKey) }

	for _, tc := range []struct {
		name string
		j    jwk
		want string
	}{
		{"small RSA", modify(jwkOf(t, "", "", &small.PublicKey), "kid", ""), "1024 bits"},
		{"RSA exponent 1", modify(jwkOf(t, "", "", &rk.PublicKey), "e", "AQ"), "e out of range"},
		{"RSA bad base64", modify(jwkOf(t, "", "", &rk.PublicKey), "n", "!!"), "rsa n"},
		{"EC short x", modify(ecJWK(), "x", b64([]byte{1, 2, 3})), "coordinates"},
		{"EC point off the curve", modify(ecJWK(), "y", b64(make([]byte, 32))), "not on curve"},
		{"EC unknown curve", modify(ecJWK(), "crv", "secp256k1"), "unsupported curve"},
		{"OKP X25519", modify(jwkOf(t, "", "", edk.Public()), "crv", "X25519"), "unsupported curve"},
		{"OKP short key", modify(jwkOf(t, "", "", edk.Public()), "x", b64([]byte{1})), "ed25519 key of 1 bytes"},
		{"symmetric key", jwk{Kty: "oct"}, "unsupported key type"},
	} {
		if _, err := parseJWK(tc.j); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want one containing %q", tc.name, err, tc.want)
		}
	}
}
