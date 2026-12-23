package config

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func write(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pgcurrent.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoad(t *testing.T) {
	t.Parallel()

	cfg, err := Load(write(t, `
auth:
  jwt:
    hs256_secret_env: SECRET
    issuer: https://auth.example.com
    audience: pgcurrent
  cookie: session
channels:
  mine:
    table: orders
    columns: [id]
    filter:
      user_id: { claim: sub }
  all:
    table: orders
    columns: [id]
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !slices.Equal(cfg.Channels.Names(), []string{"all", "mine"}) {
		t.Errorf("channels = %v, want [all mine]", cfg.Channels.Names())
	}
	a := cfg.Auth
	if a == nil || a.Cookie != "session" || a.JWT.HS256SecretEnv != "SECRET" ||
		a.JWT.Issuer != "https://auth.example.com" || a.JWT.Audience != "pgcurrent" {
		t.Errorf("auth = %+v", a)
	}

	cfg, err = Load(write(t, "channels:\n  a:\n    table: t\n    columns: [id]\n"))
	if err != nil {
		t.Fatalf("Load without auth: %v", err)
	}
	if cfg.Auth != nil {
		t.Errorf("auth = %+v, want nil without an auth section", cfg.Auth)
	}
}

func TestLoadErrors(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, content, want string
	}{
		{"no channels", "auth:\n  jwt:\n    hs256_secret_env: S\n", "no channels defined"},
		{"invalid channel", "channels:\n  a:\n    table: t\n", `channel "a": columns`},
		{"misspelled auth key", "auth:\n  jtw: {}\nchannels:\n  a:\n    table: t\n    columns: [id]\n", "jtw"},
		{"misspelled jwt key", "auth:\n  jwt:\n    jwks: x\nchannels:\n  a:\n    table: t\n    columns: [id]\n", "jwks"},
		{"unknown section", "postgres: {}\nchannels:\n  a:\n    table: t\n    columns: [id]\n", "postgres"},
		{
			"filter without auth",
			"channels:\n  mine:\n    table: t\n    columns: [id]\n    filter:\n      user_id: { claim: sub }\n",
			`channel "mine" has a filter, whose values come from clients' claims; configure auth`,
		},
	} {
		path := write(t, tc.content)
		_, err := Load(path)
		if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), path) {
			t.Errorf("%s: error %v, want one naming the file and containing %q", tc.name, err, tc.want)
		}
	}

	if _, err := Load(filepath.Join(t.TempDir(), "missing.yaml")); err == nil || !strings.Contains(err.Error(), "read config") {
		t.Errorf("missing file: error %v, want a read error", err)
	}
}
