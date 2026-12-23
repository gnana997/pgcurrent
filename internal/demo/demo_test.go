package demo

import (
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
)

// get requests path from the handler and returns the response and its body.
func get(t *testing.T, path string) (*http.Response, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	resp := rec.Result()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp, string(body)
}

func TestPage(t *testing.T) {
	t.Parallel()

	resp, body := get(t, "/")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, "text/html") {
		t.Errorf("Content-Type = %q, want text/html", got)
	}
	if !strings.Contains(body, `<script src="app.js"`) {
		t.Error("page does not load app.js")
	}
}

func TestSecurityHeaders(t *testing.T) {
	t.Parallel()

	for _, path := range []string{"/", "/app.js", "/missing"} {
		resp, _ := get(t, path)
		want := map[string]string{
			"Content-Security-Policy": contentSecurityPolicy,
			"X-Content-Type-Options":  "nosniff",
			"Referrer-Policy":         "no-referrer",
		}
		// The file server removes caching headers from error responses.
		if resp.StatusCode == http.StatusOK {
			want["Cache-Control"] = "no-cache"
		}
		for name, value := range want {
			if got := resp.Header.Get(name); got != value {
				t.Errorf("%s: %s = %q, want %q", path, name, got, value)
			}
		}
	}
}

// TestFilesReferencedByPage checks that every file the page links to is
// embedded and served with the right type: nosniff makes browsers refuse a
// script or stylesheet served with another.
func TestFilesReferencedByPage(t *testing.T) {
	t.Parallel()

	_, page := get(t, "/")
	wantType := map[string]string{
		".js":  "text/javascript",
		".css": "text/css",
		".svg": "image/svg+xml",
	}
	refs := regexp.MustCompile(`(?:src|href)="([^"]+)"`).FindAllStringSubmatch(page, -1)
	if len(refs) < 3 {
		t.Fatalf("found %d file references in the page, want at least 3", len(refs))
	}
	for _, ref := range refs {
		name := ref[1]
		resp, _ := get(t, "/"+name)
		if resp.StatusCode != http.StatusOK {
			t.Errorf("%s: status = %d, want 200", name, resp.StatusCode)
			continue
		}
		ext := name[strings.LastIndex(name, "."):]
		if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, wantType[ext]) {
			t.Errorf("%s: Content-Type = %q, want %s", name, got, wantType[ext])
		}
	}
}

// TestPageFollowsPolicy checks that the page has no inline script, style or
// event handler, which its Content-Security-Policy would block.
func TestPageFollowsPolicy(t *testing.T) {
	t.Parallel()

	_, page := get(t, "/")
	for _, pattern := range []string{
		`<script(?:\s[^>]*)?>\s*[^<\s]`, // a script element with content
		`<style`,
		`\sstyle=`,
		`\son[a-z]+=`,
	} {
		if regexp.MustCompile(pattern).MatchString(page) {
			t.Errorf("page matches %q, which the Content-Security-Policy blocks", pattern)
		}
	}
}

// TestScriptInsertsText guards the rule that row values are shown as text:
// the script must never parse strings as HTML.
func TestScriptInsertsText(t *testing.T) {
	t.Parallel()

	_, script := get(t, "/app.js")
	for _, sink := range []string{"innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval("} {
		if strings.Contains(script, sink) {
			t.Errorf("app.js uses %s; insert values with textContent instead", sink)
		}
	}
	if !strings.Contains(script, `new EventSource("events" + location.search)`) {
		t.Error(`app.js does not read the stream from "events", relative to the page`)
	}
	// Every event is named, and EventSource passes named events only to
	// listeners for their name, never to onmessage.
	if strings.Contains(script, "onmessage") {
		t.Error("app.js uses onmessage, which receives no named events")
	}
	for _, listens := range []string{
		`["insert", "update", "delete", "reset"]`,
		`addEventListener("snapshot",`,
		`addEventListener("snapshot-end",`,
	} {
		if !strings.Contains(script, listens) {
			t.Errorf("app.js does not listen for every event name: no %s", listens)
		}
	}
}

func TestUnknownFile(t *testing.T) {
	t.Parallel()

	if resp, _ := get(t, "/missing.js"); resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}
}
