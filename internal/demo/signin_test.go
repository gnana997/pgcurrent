package demo

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// fakeSign returns a token that names its subject and lifetime.
func fakeSign(sub string, ttl time.Duration) (string, error) {
	return "token-for-" + sub + "-" + ttl.String(), nil
}

func post(t *testing.T, h http.Handler, form url.Values, header map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "/sign-in", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	for k, v := range header {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestSignInOffered(t *testing.T) {
	w := httptest.NewRecorder()
	SignIn("c", false, time.Hour, fakeSign).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/sign-in", nil))
	if w.Code != http.StatusNoContent {
		t.Errorf("GET status = %d, want 204", w.Code)
	}
}

func TestSignInSetsCookie(t *testing.T) {
	for _, secure := range []bool{false, true} {
		h := SignIn("session", secure, 24*time.Hour, fakeSign)
		w := post(t, h, url.Values{"sub": {" alice "}}, map[string]string{"Sec-Fetch-Site": "same-origin"})
		if w.Code != http.StatusNoContent {
			t.Fatalf("secure=%v: status = %d, want 204; body %q", secure, w.Code, w.Body)
		}
		cookies := w.Result().Cookies()
		if len(cookies) != 1 {
			t.Fatalf("secure=%v: %d cookies set, want 1", secure, len(cookies))
		}
		c := cookies[0]
		if c.Name != "session" || c.Value != "token-for-alice-24h0m0s" || c.Path != "/" ||
			c.MaxAge != 86400 || c.Secure != secure || c.SameSite != http.SameSiteStrictMode || c.HttpOnly {
			t.Errorf("secure=%v: cookie = %+v", secure, c)
		}
	}
}

func TestSignInRefuses(t *testing.T) {
	h := SignIn("c", false, time.Hour, fakeSign)
	for _, tc := range []struct {
		name   string
		form   url.Values
		header map[string]string
		want   int
	}{
		{"other site", url.Values{"sub": {"alice"}}, map[string]string{"Sec-Fetch-Site": "cross-site"}, http.StatusForbidden},
		{"same site, other origin", url.Values{"sub": {"alice"}}, map[string]string{"Sec-Fetch-Site": "same-site"}, http.StatusForbidden},
		{"no name", url.Values{}, nil, http.StatusBadRequest},
		{"blank name", url.Values{"sub": {"   "}}, nil, http.StatusBadRequest},
		{"control character", url.Values{"sub": {"al\nice"}}, nil, http.StatusBadRequest},
		{"too long", url.Values{"sub": {strings.Repeat("é", maxSubject+1)}}, nil, http.StatusBadRequest},
	} {
		w := post(t, h, tc.form, tc.header)
		if w.Code != tc.want {
			t.Errorf("%s: status = %d, want %d", tc.name, w.Code, tc.want)
		}
		if len(w.Result().Cookies()) != 0 {
			t.Errorf("%s: a cookie was set", tc.name)
		}
	}

	// The longest name allowed, counted in characters, not bytes.
	if w := post(t, h, url.Values{"sub": {strings.Repeat("é", maxSubject)}}, nil); w.Code != http.StatusNoContent {
		t.Errorf("%d characters: status = %d, want 204", maxSubject, w.Code)
	}

	failing := SignIn("c", false, time.Hour, func(string, time.Duration) (string, error) { return "", errors.New("no") })
	if w := post(t, failing, url.Values{"sub": {"alice"}}, nil); w.Code != http.StatusInternalServerError || len(w.Result().Cookies()) != 0 {
		t.Errorf("failing sign: status = %d with %d cookies, want 500 and none", w.Code, len(w.Result().Cookies()))
	}

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodDelete, "/sign-in", nil))
	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("DELETE status = %d, want 405", w.Code)
	}
}
