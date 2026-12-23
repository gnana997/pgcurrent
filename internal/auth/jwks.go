package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"sync"
	"time"
)

const (
	// minRefetch is the least time between fetches of the key set. A token
	// signed with an unknown key causes a fetch, since the provider may
	// have rotated its keys, but a flood of such tokens must not make
	// pgcurrent flood the provider.
	minRefetch = time.Minute
	// maxKeyAge is how long fetched keys are used before fetching them
	// again, so that keys the provider withdrew stop being trusted.
	maxKeyAge = time.Hour
	// maxKeySetSize bounds the response read from the key set's URL.
	maxKeySetSize = 1 << 20
)

// keySet is a JSON Web Key Set (RFC 7517) fetched from a URL, with its
// public signing keys cached by key ID. It is safe for concurrent use.
type keySet struct {
	url    string
	client *http.Client
	now    func() time.Time // the clock, replaced in tests

	mu      sync.Mutex
	keys    map[string]publicKey // by key ID
	fetched time.Time            // when the last fetch was attempted
}

// publicKey is a key from the set, with the algorithm it is for, if the
// set says.
type publicKey struct {
	key crypto.PublicKey
	alg string
}

// jwk is a JSON Web Key, with the members pgcurrent reads.
type jwk struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	Crv string `json:"crv"`
	N   string `json:"n"`
	E   string `json:"e"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

func newKeySet(url string, client *http.Client) *keySet {
	return &keySet{url: url, client: client, now: time.Now}
}

// key returns the key with ID kid, for verifying a token signed with alg.
// If the set has no such key, or its keys are older than maxKeyAge, the
// set is fetched again, at most once every minRefetch; if that fetch fails,
// the keys already fetched stay in use. A token without a key ID is
// accepted only from a set of one key.
//
// The lock is held during a fetch, so that concurrent requests wait for
// one fetch rather than each making their own.
func (s *keySet) key(ctx context.Context, kid, alg string) (crypto.PublicKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k, ok := s.lookup(kid)
	stale := s.now().Sub(s.fetched) >= maxKeyAge
	if (!ok || stale) && s.now().Sub(s.fetched) >= minRefetch {
		if err := s.fetch(ctx); err != nil && !ok {
			return nil, err
		}
		k, ok = s.lookup(kid)
	}
	if !ok {
		return nil, fmt.Errorf("no key %q in the key set", kid)
	}
	if k.alg != "" && k.alg != alg {
		return nil, fmt.Errorf("key %q is for %s, not %s", kid, k.alg, alg)
	}
	return k.key, nil
}

// lookup returns the key with ID kid. s.mu must be held.
func (s *keySet) lookup(kid string) (publicKey, bool) {
	if kid == "" && len(s.keys) == 1 {
		for _, k := range s.keys {
			return k, true
		}
	}
	k, ok := s.keys[kid]
	return k, ok
}

// fetch replaces the keys with those at s.url. Keys that are not for
// signatures, or of a type or size pgcurrent does not support, are left
// out; a set with none left is an error. s.mu must be held.
func (s *keySet) fetch(ctx context.Context) error {
	s.fetched = s.now()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.url, nil)
	if err != nil {
		return fmt.Errorf("fetch key set: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("fetch key set: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("fetch key set: %s returned %s", s.url, resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxKeySetSize+1))
	if err != nil {
		return fmt.Errorf("fetch key set: %w", err)
	}
	if len(body) > maxKeySetSize {
		return fmt.Errorf("fetch key set: larger than %d bytes", maxKeySetSize)
	}

	var set struct {
		Keys []jwk `json:"keys"`
	}
	if err := json.Unmarshal(body, &set); err != nil {
		return fmt.Errorf("fetch key set: %w", err)
	}
	keys := make(map[string]publicKey)
	for _, j := range set.Keys {
		if j.Use != "" && j.Use != "sig" {
			continue
		}
		k, err := parseJWK(j)
		if err != nil {
			continue // a key type this server cannot use; others may do
		}
		keys[j.Kid] = k
	}
	if len(keys) == 0 {
		return fmt.Errorf("fetch key set: no usable signing keys at %s", s.url)
	}
	s.keys = keys
	return nil
}

// ecCurves are the elliptic curves of ES256, ES384 and ES512 keys, with
// the size of their coordinates in bytes.
var ecCurves = map[string]struct {
	curve elliptic.Curve
	size  int
}{
	"P-256": {elliptic.P256(), 32},
	"P-384": {elliptic.P384(), 48},
	"P-521": {elliptic.P521(), 66},
}

// minRSABits is the smallest RSA key accepted, as RFC 7518 requires for
// RS256 and its relatives.
const minRSABits = 2048

// parseJWK returns the public key j holds: an RSA key, an elliptic curve
// key on P-256, P-384 or P-521, or an Ed25519 key.
func parseJWK(j jwk) (publicKey, error) {
	b64 := base64.RawURLEncoding
	switch j.Kty {
	case "RSA":
		n, err := b64.DecodeString(j.N)
		if err != nil {
			return publicKey{}, fmt.Errorf("rsa n: %w", err)
		}
		e, err := b64.DecodeString(j.E)
		if err != nil {
			return publicKey{}, fmt.Errorf("rsa e: %w", err)
		}
		bigE := new(big.Int).SetBytes(e)
		if !bigE.IsInt64() || bigE.Int64() < 3 || bigE.Int64() > 1<<31-1 {
			return publicKey{}, errors.New("rsa e out of range")
		}
		key := &rsa.PublicKey{N: new(big.Int).SetBytes(n), E: int(bigE.Int64())}
		if key.N.BitLen() < minRSABits {
			return publicKey{}, fmt.Errorf("rsa key of %d bits, want at least %d", key.N.BitLen(), minRSABits)
		}
		return publicKey{key, j.Alg}, nil

	case "EC":
		c, ok := ecCurves[j.Crv]
		if !ok {
			return publicKey{}, fmt.Errorf("unsupported curve %q", j.Crv)
		}
		x, err := b64.DecodeString(j.X)
		if err != nil {
			return publicKey{}, fmt.Errorf("ec x: %w", err)
		}
		y, err := b64.DecodeString(j.Y)
		if err != nil {
			return publicKey{}, fmt.Errorf("ec y: %w", err)
		}
		if len(x) != c.size || len(y) != c.size {
			return publicKey{}, fmt.Errorf("ec coordinates of %d and %d bytes, want %d", len(x), len(y), c.size)
		}
		// The uncompressed point encoding: 0x04, then x, then y. Parsing
		// checks that the point is on the curve.
		point := append(append([]byte{4}, x...), y...)
		key, err := ecdsa.ParseUncompressedPublicKey(c.curve, point)
		if err != nil {
			return publicKey{}, err
		}
		return publicKey{key, j.Alg}, nil

	case "OKP":
		if j.Crv != "Ed25519" {
			return publicKey{}, fmt.Errorf("unsupported curve %q", j.Crv)
		}
		x, err := b64.DecodeString(j.X)
		if err != nil {
			return publicKey{}, fmt.Errorf("okp x: %w", err)
		}
		if len(x) != ed25519.PublicKeySize {
			return publicKey{}, fmt.Errorf("ed25519 key of %d bytes, want %d", len(x), ed25519.PublicKeySize)
		}
		return publicKey{ed25519.PublicKey(x), j.Alg}, nil
	}
	return publicKey{}, fmt.Errorf("unsupported key type %q", j.Kty)
}
