// Command demogif records the README's demo GIF: alice and bob each watch
// their own orders on the demo page, side by side, while SQL typed below
// them inserts an order of alice's, ships it, and gives it to bob.
//
// It runs against the development database (make db-up), on a schema of its
// own that it drops when it ends, with a pgcurrent of its own on a
// temporary slot. It needs Chrome or Chromium, and ffmpeg.
//
// Usage, from the repository's root:
//
//	make demo-gif
//
// or
//
//	go build -o bin/pgcurrent ./cmd/pgcurrent
//	go -C scripts/demogif run . -pgcurrent "$PWD/bin/pgcurrent" -out "$PWD/docs/demo.gif"
package main

import (
	"bufio"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/chromedp/cdproto/cdp"
	"github.com/chromedp/cdproto/emulation"
	"github.com/chromedp/chromedp"
	"github.com/jackc/pgx/v5"
)

var (
	//go:embed schema.sql
	schemaSQL string
	//go:embed drop.sql
	dropSQL string
	//go:embed pgcurrent.yaml
	config []byte
	//go:embed terminal.html
	terminalHTML string
)

// developmentSecret is pgcurrent's published development secret: with it,
// the demo page signs browsers in as anyone.
const developmentSecret = "pgcurrent-development-secret-not-for-production"

// The recording's layout: two pages side by side, a gap between them, and
// the terminal below both.
const (
	pageWidth      = 520
	pageHeight     = 540
	gap            = 4
	terminalHeight = 96
	fps            = 10
)

// steps are the statements typed and run, in order, and the pause after
// each, for the pages to show what it did.
var steps = []struct {
	sql   string
	pause time.Duration
}{
	{"INSERT INTO orders (user_id, item, amount) VALUES ('alice', 'Desk lamp', 22.00);", 2500 * time.Millisecond},
	{"UPDATE orders SET status = 'shipped' WHERE item = 'Desk lamp';", 2500 * time.Millisecond},
	{"UPDATE orders SET user_id = 'bob' WHERE item = 'Desk lamp';", 3500 * time.Millisecond},
}

func main() {
	bin := flag.String("pgcurrent", "bin/pgcurrent", "the pgcurrent binary to record")
	adminDB := flag.String("db", "postgres://postgres:postgres@127.0.0.1:5432/app?sslmode=disable", "database URL of a user that can create schemas and publications")
	streamDB := flag.String("stream-db", "postgres://pgcurrent:pgcurrent@127.0.0.1:5432/app?sslmode=disable", "database URL pgcurrent streams from")
	addr := flag.String("addr", "127.0.0.1:8093", "address for the recorded pgcurrent")
	out := flag.String("out", "docs/demo.gif", "GIF to write")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	if err := run(ctx, *bin, *adminDB, *streamDB, *addr, *out); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, bin, adminDB, streamDB, addr, out string) error {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		return errors.New("ffmpeg is required: install it, then run again")
	}
	db, err := pgx.Connect(ctx, adminDB)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() {
		if _, err := db.Exec(context.WithoutCancel(ctx), dropSQL); err != nil {
			log.Printf("drop the demo schema: %v", err)
		}
		_ = db.Close(context.WithoutCancel(ctx))
	}()
	if _, err := db.Exec(ctx, schemaSQL); err != nil {
		return fmt.Errorf("create the demo schema: %w", err)
	}
	// The statements shown are the statements run.
	if _, err := db.Exec(ctx, "SET search_path = pgcurrent_demo"); err != nil {
		return err
	}

	dir, err := os.MkdirTemp("", "demogif")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()

	stop, err := startPgcurrent(ctx, bin, streamDB, addr, dir)
	if err != nil {
		return err
	}
	defer stop()

	browser, cancelBrowser := chromedp.NewExecAllocator(ctx,
		append(chromedp.DefaultExecAllocatorOptions[:], chromedp.Flag("hide-scrollbars", true))...)
	defer cancelBrowser()
	first, cancelFirst := chromedp.NewContext(browser)
	defer cancelFirst()
	if err := chromedp.Do(first); err != nil { // starts the browser
		return fmt.Errorf("start Chrome: %w", err)
	}

	page := "http://" + addr + "/?channels=my_orders"
	var tabs []context.Context
	for _, user := range []string{"alice", "bob"} {
		// A browser context of its own, for a cookie of its own.
		tab, cancelTab := chromedp.NewContext(first, chromedp.WithNewBrowserContext())
		defer cancelTab()
		if err := signIn(tab, page, user); err != nil {
			return fmt.Errorf("sign in as %s: %w", user, err)
		}
		tabs = append(tabs, tab)
	}
	terminal, cancelTerminal := chromedp.NewContext(first)
	defer cancelTerminal()
	if err := chromedp.Do(terminal,
		chromedp.EmulateViewport(2*pageWidth+gap, terminalHeight),
		chromedp.Navigate("data:text/html,"+url.PathEscape(terminalHTML)),
	); err != nil {
		return fmt.Errorf("open the terminal: %w", err)
	}
	tabs = append(tabs, terminal)

	frames := filepath.Join(dir, "frames")
	if err := os.Mkdir(frames, 0o755); err != nil {
		return err
	}
	rec := record(ctx, tabs, frames)
	err = play(ctx, db, terminal)
	n, elapsed, recErr := rec()
	if err = errors.Join(err, recErr); err != nil {
		return err
	}
	return encode(ctx, frames, len(tabs), float64(n)/elapsed.Seconds(), out)
}

// startPgcurrent starts bin on addr with the demo's configuration, written
// to dir, and returns once it streams, with a func that stops it.
func startPgcurrent(ctx context.Context, bin, db, addr, dir string) (stop func(), err error) {
	cfg := filepath.Join(dir, "pgcurrent.yaml")
	if err := os.WriteFile(cfg, config, 0o644); err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, bin, "-config", cfg, "-db", db, "-addr", addr,
		"-publication", "pgcurrent_demo", "-slot", "pgcurrent_demo", "-temporary-slot")
	cmd.Env = append(os.Environ(), "PGCURRENT_JWT_SECRET="+developmentSecret)
	logs, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start pgcurrent: %w", err)
	}
	stop = func() {
		_ = cmd.Process.Signal(os.Interrupt)
		_ = cmd.Wait()
	}
	streaming := make(chan struct{})
	var tail []string
	go func() {
		sc := bufio.NewScanner(logs)
		for sc.Scan() {
			if len(tail) < 20 {
				tail = append(tail, sc.Text())
			}
			if strings.Contains(sc.Text(), `msg="streaming started"`) {
				close(streaming)
				break
			}
		}
		_, _ = io.Copy(io.Discard, logs)
	}()
	select {
	case <-streaming:
		return stop, nil
	case <-time.After(15 * time.Second):
		stop()
		return nil, fmt.Errorf("pgcurrent did not start streaming within 15s:\n%s", strings.Join(tail, "\n"))
	}
}

// signIn opens page in tab, dark and of the recording's size, signs in as
// user and waits until the stream is live with the user's rows.
func signIn(tab context.Context, page, user string) error {
	dark := chromedp.Func(func(ctx context.Context, t *chromedp.Target) error {
		_, err := cdp.Call(ctx, t, emulation.SetEmulatedMedia, emulation.SetEmulatedMediaParams{
			Features: []*emulation.MediaFeature{{Name: "prefers-color-scheme", Value: "dark"}},
		})
		return err
	})
	sub, err := json.Marshal(user)
	if err != nil {
		return err
	}
	return chromedp.Do(tab,
		chromedp.EmulateViewport(pageWidth, pageHeight),
		dark,
		chromedp.Navigate(page),
		chromedp.Evaluate[chromedp.Void](
			fmt.Sprintf(`fetch("sign-in", {method: "POST", body: new URLSearchParams({sub: %s})}).then((r) => { if (!r.ok) throw new Error(r.status) })`, sub),
			chromedp.EvalAwaitPromise),
		chromedp.Navigate(page),
		chromedp.Poll[chromedp.Void](`document.getElementById("status").dataset.state === "live" && document.querySelector(".tx") !== null`,
			chromedp.WithPollingTimeout(10*time.Second)),
	)
}

// play types and runs each step's statement, pausing after each.
func play(ctx context.Context, db *pgx.Conn, terminal context.Context) error {
	pause := func(d time.Duration) error {
		select {
		case <-time.After(d):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := pause(1200 * time.Millisecond); err != nil {
		return err
	}
	for _, s := range steps {
		text, err := json.Marshal(s.sql)
		if err != nil {
			return err
		}
		if err := chromedp.Do(terminal, chromedp.Evaluate[chromedp.Void](
			fmt.Sprintf("typeLine(%s, 28)", text), chromedp.EvalAwaitPromise)); err != nil {
			return err
		}
		tag, err := db.Exec(ctx, s.sql)
		if err != nil {
			return fmt.Errorf("%s: %w", s.sql, err)
		}
		result, err := json.Marshal(tag.String())
		if err != nil {
			return err
		}
		if err := chromedp.Do(terminal, chromedp.Evaluate[chromedp.Void](fmt.Sprintf("ran(%s)", result))); err != nil {
			return err
		}
		if err := pause(s.pause); err != nil {
			return err
		}
	}
	return nil
}

// record captures each tab fps times a second, as dir/<tab>-<frame>.png,
// until the func it returns is called, which returns the frames captured
// and over how long.
func record(ctx context.Context, tabs []context.Context, dir string) func() (int, time.Duration, error) {
	done := make(chan struct{})
	var (
		n      int
		err    error
		finish sync.WaitGroup
	)
	start := time.Now()
	finish.Go(func() {
		tick := time.NewTicker(time.Second / fps)
		defer tick.Stop()
		for {
			var shots sync.WaitGroup
			errs := make([]error, len(tabs))
			for i, tab := range tabs {
				shots.Go(func() {
					png, e := chromedp.Run(tab, chromedp.CaptureScreenshot())
					if e == nil {
						e = os.WriteFile(filepath.Join(dir, fmt.Sprintf("%d-%05d.png", i, n)), png, 0o644)
					}
					errs[i] = e
				})
			}
			shots.Wait()
			if err = errors.Join(errs...); err != nil {
				return
			}
			n++
			select {
			case <-done:
				return
			case <-ctx.Done():
				err = ctx.Err()
				return
			case <-tick.C:
			}
		}
	})
	return func() (int, time.Duration, error) {
		close(done)
		finish.Wait()
		return n, time.Since(start), err
	}
}

// encode joins the frames of the tabs, the first two side by side and the
// third below them, into a GIF at rate frames a second.
func encode(ctx context.Context, dir string, tabs int, rate float64, out string) error {
	if tabs != 3 {
		return fmt.Errorf("want 3 tabs, have %d", tabs)
	}
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		return err
	}
	r := fmt.Sprintf("%.3f", rate)
	args := []string{"-y", "-loglevel", "error"}
	for i := range tabs {
		args = append(args, "-framerate", r, "-i", filepath.Join(dir, fmt.Sprintf("%d-%%05d.png", i)))
	}
	args = append(args,
		"-filter_complex", fmt.Sprintf(
			"[0]pad=iw+%d:ih:0:0:color=0x2a3846[left];[left][1]hstack[top];[top][2]vstack,fps=%d,"+
				"split[a][b];[a]palettegen=max_colors=128:stats_mode=diff[p];"+
				"[b][p]paletteuse=dither=bayer:bayer_scale=5:diff_mode=rectangle", gap, fps),
		"-loop", "0", out)
	cmd := exec.CommandContext(ctx, "ffmpeg", args...)
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("ffmpeg: %w", err)
	}
	return nil
}
