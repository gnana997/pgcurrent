// Package auth verifies clients' JSON Web Tokens and returns their claims.
//
// Tokens are signed with HS256 and a shared secret, or with a key from a
// JSON Web Key Set (JWKS) published by an identity provider. Clients send
// them in an "Authorization: Bearer" header or, from browsers, whose
// EventSource cannot set headers, in a cookie.
package auth

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/gnana997/pgcurrent/internal/channel"
)

// Config is the auth section of the configuration file.
type Config struct {
	JWT JWTConfig `yaml:"jwt"`
	// Cookie names the cookie browsers send the token in. It defaults to
	// DefaultCookie.
	Cookie string `yaml:"cookie"`
}

// JWTConfig says how tokens are verified. Exactly one of JWKSURL and
// HS256SecretEnv is set.
type JWTConfig struct {
	// JWKSURL is the identity provider's key set, as in
	// https://auth.example.com/.well-known/jwks.json. Tokens must be signed
	// with one of its keys, with RS256, PS256, ES256, EdDSA or a relative.
	JWKSURL string `yaml:"jwks_url"`
	// HS256SecretEnv names the environment variable holding the secret of
	// tokens signed with HS256. The secret itself never appears in the
	// configuration file, so the file can be committed.
	HS256SecretEnv string `yaml:"hs256_secret_env"`
	// Issuer, if set, must equal tokens' iss claim.
	Issuer string `yaml:"issuer"`
	// Audience, if set, must be in tokens' aud claim.
	Audience string `yaml:"audience"`
}

// DefaultCookie is the cookie browsers send the token in, unless the
// configuration names another.
const DefaultCookie = "pgcurrent_token"

// DevelopmentSecret is the HS256 secret of pgcurrent's development setup.
// It is published, so anyone can sign tokens with it: a server that uses it
// lets anyone in as anyone, and may as well offer to sign them in (see
// Authenticator.Sign).
const DevelopmentSecret = "pgcurrent-development-secret-not-for-production"

const (
	// leeway is the clock difference allowed with the token's issuer when
	// checking exp, nbf and iat.
	leeway = 30 * time.Second
	// minSecretLen is the shortest HS256 secret accepted: RFC 7518 requires
	// a key at least as long as the hash, 256 bits.
	minSecretLen = 32
	// fetchTimeout bounds each fetch of the key set.
	fetchTimeout = 10 * time.Second
)

// jwksAlgorithms are the signing algorithms accepted with a key set.
// HS256 is not among them: a key set's public key must never be usable as
// an HMAC secret.
var jwksAlgorithms = []string{
	"RS256", "RS384", "RS512",
	"PS256", "PS384", "PS512",
	"ES256", "ES384", "ES512",
	"EdDSA",
}

// cookieNameRe matches valid cookie names (RFC 6265 tokens).
var cookieNameRe = regexp.MustCompile("^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")

// ErrNoToken reports a request without a token.
var ErrNoToken = errors.New("no token")

// Authenticator verifies the tokens of requests.
type Authenticator struct {
	parser   *jwt.Parser
	cookie   string
	secret   []byte  // with HS256
	keys     *keySet // with a key set
	issuer   string  // required iss claim, if any
	audience string  // required aud claim, if any
}

// New returns an Authenticator for cfg. getenv looks up environment
// variables, such as the HS256 secret's. With a key set, the set is fetched
// before New returns, so that a wrong URL is reported at startup; client
// makes the requests, and nil means a client with a 10-second timeout.
func New(ctx context.Context, cfg Config, getenv func(string) string, client *http.Client) (*Authenticator, error) {
	a := &Authenticator{cookie: cfg.Cookie, issuer: cfg.JWT.Issuer, audience: cfg.JWT.Audience}
	if a.cookie == "" {
		a.cookie = DefaultCookie
	}
	if !cookieNameRe.MatchString(a.cookie) {
		return nil, fmt.Errorf("auth.cookie: invalid cookie name %q", a.cookie)
	}

	opts := []jwt.ParserOption{jwt.WithExpirationRequired(), jwt.WithLeeway(leeway)}
	if cfg.JWT.Issuer != "" {
		opts = append(opts, jwt.WithIssuer(cfg.JWT.Issuer))
	}
	if cfg.JWT.Audience != "" {
		opts = append(opts, jwt.WithAudience(cfg.JWT.Audience))
	}

	switch jc := cfg.JWT; {
	case jc.JWKSURL != "" && jc.HS256SecretEnv == "":
		if err := checkKeySetURL(jc.JWKSURL); err != nil {
			return nil, err
		}
		if client == nil {
			client = &http.Client{Timeout: fetchTimeout}
		}
		a.keys = newKeySet(jc.JWKSURL, client)
		a.keys.mu.Lock()
		err := a.keys.fetch(ctx)
		a.keys.mu.Unlock()
		if err != nil {
			return nil, fmt.Errorf("auth.jwt.jwks_url: %w", err)
		}
		opts = append(opts, jwt.WithValidMethods(jwksAlgorithms))

	case jc.HS256SecretEnv != "" && jc.JWKSURL == "":
		secret := getenv(jc.HS256SecretEnv)
		if secret == "" {
			return nil, fmt.Errorf("auth.jwt.hs256_secret_env: environment variable %s is not set", jc.HS256SecretEnv)
		}
		if len(secret) < minSecretLen {
			return nil, fmt.Errorf("auth.jwt.hs256_secret_env: the secret in %s must be at least %d bytes", jc.HS256SecretEnv, minSecretLen)
		}
		a.secret = []byte(secret)
		opts = append(opts, jwt.WithValidMethods([]string{"HS256"}))

	default:
		return nil, errors.New("auth.jwt: set either jwks_url or hs256_secret_env")
	}
	a.parser = jwt.NewParser(opts...)
	return a, nil
}

// Cookie returns the name of the cookie browsers send the token in.
func (a *Authenticator) Cookie() string {
	return a.cookie
}

// Development reports whether a verifies tokens signed with
// DevelopmentSecret, which anyone can sign.
func (a *Authenticator) Development() bool {
	return a.keys == nil && string(a.secret) == DevelopmentSecret
}

// ErrNotDevelopment reports a token asked of an Authenticator that does
// not use DevelopmentSecret.
var ErrNotDevelopment = errors.New("tokens are signed here only with the development secret")

// Sign returns a token for subject sub, valid for ttl, that a accepts. It
// signs only with DevelopmentSecret, which anyone can sign with anyway:
// with any other secret, tokens must come from where the secret is kept.
func (a *Authenticator) Sign(sub string, ttl time.Duration) (string, error) {
	if !a.Development() {
		return "", ErrNotDevelopment
	}
	now := time.Now()
	claims := jwt.MapClaims{"sub": sub, "iat": now.Unix(), "exp": now.Add(ttl).Unix()}
	if a.issuer != "" {
		claims["iss"] = a.issuer
	}
	if a.audience != "" {
		claims["aud"] = a.audience
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(a.secret)
}

// checkKeySetURL requires HTTPS, except on the loopback interface: keys
// fetched over plain HTTP could be replaced by anyone on the path.
func checkKeySetURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("auth.jwt.jwks_url: %w", err)
	}
	switch {
	case u.Scheme == "https" && u.Host != "":
		return nil
	case u.Scheme == "http" && isLoopback(u.Hostname()):
		return nil
	}
	return fmt.Errorf("auth.jwt.jwks_url: %q must be an https URL", raw)
}

func isLoopback(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Authenticate verifies the token of r, from its Authorization header or,
// without one, its cookie, and returns the token's claims and the time it
// stops being accepted: its exp, plus the leeway for clock differences. A
// stream that ends then is refused when it reconnects with the same token,
// rather than accepted and ended at once. The token must be signed as
// configured, unexpired, and from the configured issuer and for the
// configured audience, if any.
func (a *Authenticator) Authenticate(r *http.Request) (channel.Claims, time.Time, error) {
	raw, err := a.token(r)
	if err != nil {
		return nil, time.Time{}, err
	}
	claims := jwt.MapClaims{}
	keyfunc := func(t *jwt.Token) (any, error) {
		if a.keys == nil {
			return a.secret, nil
		}
		kid, _ := t.Header["kid"].(string)
		return a.keys.key(r.Context(), kid, t.Method.Alg())
	}
	if _, err := a.parser.ParseWithClaims(raw, claims, keyfunc); err != nil {
		return nil, time.Time{}, fmt.Errorf("invalid token: %w", err)
	}
	exp, err := claims.GetExpirationTime()
	if err != nil || exp == nil { // the parser requires exp: unreachable
		return nil, time.Time{}, errors.New("invalid token: no expiry")
	}
	return channel.Claims(claims), exp.Add(leeway), nil
}

// token returns the token r carries: in an "Authorization: Bearer" header
// if r has an Authorization header, else in the cookie.
func (a *Authenticator) token(r *http.Request) (string, error) {
	if h := r.Header.Get("Authorization"); h != "" {
		scheme, tok, ok := strings.Cut(h, " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") || strings.TrimSpace(tok) == "" {
			return "", errors.New(`authorization header is not "Bearer <token>"`)
		}
		return strings.TrimSpace(tok), nil
	}
	if c, err := r.Cookie(a.cookie); err == nil && c.Value != "" {
		return c.Value, nil
	}
	return "", ErrNoToken
}
