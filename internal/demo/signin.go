package demo

import (
	"net/http"
	"strings"
	"time"
	"unicode"
)

// maxSubject is the longest name a browser may sign in as, in characters.
const maxSubject = 64

// SignIn returns a handler for the page's sign-in, served at sign-in beside
// it. It is meant only for servers whose tokens anyone can sign anyway, as
// with the published development secret: it signs a browser in as whoever
// it asks.
//
// GET answers 204 No Content, so the page can tell that signing in is
// offered. POST, with a form value sub, sets cookie to a token for sub
// from sign, valid for ttl, and marked Secure if secure is set. The cookie
// is not HttpOnly: the page reads its token to show who is signed in.
func SignIn(cookie string, secure bool, ttl time.Duration, sign func(sub string, ttl time.Duration) (string, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		switch r.Method {
		case http.MethodGet:
			w.WriteHeader(http.StatusNoContent)
			return
		case http.MethodPost:
		default:
			w.Header().Set("Allow", "GET, POST")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		// Only the page itself signs in: browsers mark requests from other
		// sites, which could otherwise sign a visitor in as someone else.
		if site := r.Header.Get("Sec-Fetch-Site"); site != "" && site != "same-origin" {
			http.Error(w, "sign in from the page itself", http.StatusForbidden)
			return
		}
		sub := strings.TrimSpace(r.PostFormValue("sub"))
		if !validSubject(sub) {
			http.Error(w, "sub must be 1 to 64 printable characters", http.StatusBadRequest)
			return
		}
		token, err := sign(sub, ttl)
		if err != nil {
			http.Error(w, "could not sign in", http.StatusInternalServerError)
			return
		}
		http.SetCookie(w, &http.Cookie{
			Name:     cookie,
			Value:    token,
			Path:     "/",
			MaxAge:   int(ttl / time.Second),
			Secure:   secure,
			SameSite: http.SameSiteStrictMode,
		})
		w.WriteHeader(http.StatusNoContent)
	})
}

// validSubject reports whether sub is a name to sign in as: 1 to
// maxSubject printable characters.
func validSubject(sub string) bool {
	n := 0
	for _, r := range sub {
		if !unicode.IsPrint(r) {
			return false
		}
		n++
	}
	return n >= 1 && n <= maxSubject
}
