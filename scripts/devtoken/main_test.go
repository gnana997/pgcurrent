package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/auth"
)

func TestSignVerifies(t *testing.T) {
	t.Parallel()

	const secret = "a-development-secret-of-32-bytes!"
	extra := claimFlags{}
	for _, s := range []string{"stores=[1,2]", "team=red"} {
		if err := extra.Set(s); err != nil {
			t.Fatal(err)
		}
	}
	token, err := sign(secret, "alice", time.Hour, extra)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}

	a, err := auth.New(t.Context(), auth.Config{JWT: auth.JWTConfig{HS256SecretEnv: "S"}},
		func(string) string { return secret }, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodGet, "/events", nil)
	r.AddCookie(&http.Cookie{Name: auth.DefaultCookie, Value: token})
	claims, _, err := a.Authenticate(r)
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if claims["sub"] != "alice" || claims["team"] != "red" || len(claims["stores"].([]any)) != 2 {
		t.Errorf("claims = %v", claims)
	}
	exp, ok := claims["exp"].(float64)
	if d := time.Until(time.Unix(int64(exp), 0)); !ok || d < 59*time.Minute || d > time.Hour {
		t.Errorf("exp = %v, %v from now; want an hour", claims["exp"], d)
	}
}

func TestClaimFlags(t *testing.T) {
	t.Parallel()

	for _, bad := range []string{"novalue", "=x"} {
		if err := (claimFlags{}).Set(bad); err == nil {
			t.Errorf("Set(%q) = nil, want an error", bad)
		}
	}
}
