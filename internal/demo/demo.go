// Package demo serves a page that shows the event stream live in a browser.
//
// The page's files are embedded in the binary, so pgcurrent needs nothing
// on disk to serve them.
package demo

import (
	"embed"
	"io/fs"
	"net/http"
)

// static holds the page. The embed directive is read by the compiler: the
// files under static/ become part of the binary.
//
//go:embed static
var static embed.FS

// contentSecurityPolicy allows the page to load only its own files and to
// connect only to its own origin, where the event stream is. Row values are
// shown as text, and this policy stops any script that is not the page's
// own from running even if that were ever to fail.
const contentSecurityPolicy = "default-src 'none'; script-src 'self'; style-src 'self'; " +
	"img-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

// Handler returns an http.Handler that serves the page at / and its files
// next to it. The page reads the stream from "events", relative to its own
// URL, so the handler is meant to be mounted beside the event stream.
func Handler() http.Handler {
	files, err := fs.Sub(static, "static")
	if err != nil {
		panic(err) // unreachable: the directory is embedded at build time
	}
	fileServer := http.FileServerFS(files)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := w.Header()
		header.Set("Content-Security-Policy", contentSecurityPolicy)
		header.Set("X-Content-Type-Options", "nosniff")
		header.Set("Referrer-Policy", "no-referrer")
		// Embedded files have no modification time to revalidate with, so
		// ask browsers not to reuse a stale copy after an upgrade.
		header.Set("Cache-Control", "no-cache")
		fileServer.ServeHTTP(w, r)
	})
}
