// Command devtoken prints a link that signs the demo page in, with a token
// signed with the development secret in $PGCURRENT_JWT_SECRET, for trying
// authentication and filtered channels locally. It is a development tool:
// in production, tokens come from an identity provider.
//
// Usage:
//
//	devtoken -sub alice [-url http://localhost:8080/] [-ttl 1h] [-claim name=value]...
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// claimFlags collects repeated -claim flags.
type claimFlags map[string]any

func (c claimFlags) String() string { return fmt.Sprint(map[string]any(c)) }

// Set parses name=value. A value that is JSON, such as 7 or [1,2], keeps
// its type; any other value is a string.
func (c claimFlags) Set(s string) error {
	name, value, ok := strings.Cut(s, "=")
	if !ok || name == "" {
		return errors.New("want name=value")
	}
	var v any
	if err := json.Unmarshal([]byte(value), &v); err != nil {
		v = value
	}
	c[name] = v
	return nil
}

func main() {
	sub := flag.String("sub", "", "the token's subject, its sub claim, e.g. alice")
	page := flag.String("url", "http://localhost:8080/", "the demo page to sign in to; empty prints the token alone")
	ttl := flag.Duration("ttl", time.Hour, "how long the token is valid")
	extra := claimFlags{}
	flag.Var(extra, "claim", "another claim, as name=value; repeatable")
	flag.Parse()

	secret := os.Getenv("PGCURRENT_JWT_SECRET")
	if *sub == "" || secret == "" {
		fmt.Fprintln(os.Stderr, "devtoken: -sub and $PGCURRENT_JWT_SECRET are required")
		os.Exit(2)
	}
	token, err := sign(secret, *sub, *ttl, extra)
	if err != nil {
		fmt.Fprintln(os.Stderr, "devtoken:", err)
		os.Exit(1)
	}
	if *page == "" {
		fmt.Println(token)
		return
	}
	// The fragment never reaches the server; the page moves the token
	// into the cookie pgcurrent reads.
	fmt.Println(*page + "#token=" + token)
}

// sign returns an HS256 token for sub, valid for ttl, with the extra claims.
func sign(secret, sub string, ttl time.Duration, extra map[string]any) (string, error) {
	now := time.Now()
	claims := jwt.MapClaims{"sub": sub, "iat": now.Unix(), "exp": now.Add(ttl).Unix()}
	for k, v := range extra {
		claims[k] = v
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(secret))
}
