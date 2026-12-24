package auth

import (
	"errors"
	"testing"
	"time"
)

func developmentConfig() Config {
	return Config{JWT: JWTConfig{HS256SecretEnv: "DEV_SECRET", Issuer: "dev-issuer", Audience: "dev-audience"}}
}

func newDevelopmentAuth(t *testing.T, cfg Config) *Authenticator {
	t.Helper()
	a, err := New(t.Context(), cfg, func(name string) string {
		if name == "DEV_SECRET" {
			return DevelopmentSecret
		}
		return ""
	}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

// TestSignWithDevelopmentSecret checks that, with the development secret,
// Sign makes tokens the authenticator accepts, with the configured issuer
// and audience.
func TestSignWithDevelopmentSecret(t *testing.T) {
	a := newDevelopmentAuth(t, developmentConfig())
	if !a.Development() {
		t.Fatal("Development() = false with the development secret")
	}
	tok, err := a.Sign("alice", time.Hour)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	claims, exp, err := a.Authenticate(bearer(tok))
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if claims["sub"] != "alice" {
		t.Errorf("sub = %v, want alice", claims["sub"])
	}
	if until := time.Until(exp); until < 59*time.Minute || until > time.Hour+time.Minute {
		t.Errorf("token expires in %v, want an hour", until)
	}
}

// TestSignWithOtherSecret checks that Sign never signs with a secret of a
// server's own, which only its identity provider may sign with.
func TestSignWithOtherSecret(t *testing.T) {
	a := newAuth(t, hs256Config())
	if a.Development() {
		t.Fatal("Development() = true with a secret of the server's own")
	}
	if tok, err := a.Sign("alice", time.Hour); !errors.Is(err, ErrNotDevelopment) || tok != "" {
		t.Errorf("Sign = %q, %v; want no token and ErrNotDevelopment", tok, err)
	}
}

func TestCookie(t *testing.T) {
	if got := newAuth(t, hs256Config()).Cookie(); got != DefaultCookie {
		t.Errorf("Cookie() = %q, want %q", got, DefaultCookie)
	}
	cfg := hs256Config()
	cfg.Cookie = "session"
	if got := newAuth(t, cfg).Cookie(); got != "session" {
		t.Errorf("Cookie() = %q, want session", got)
	}
}
