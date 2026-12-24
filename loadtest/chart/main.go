// Command chart draws the results of loadtest/run.sh as SVG charts: one run
// on the all channel and one on mine, each over the same numbers of
// clients.
//
// Usage:
//
//	go run ./loadtest/chart -results docs/performance/data -out docs/performance
//
// The results directory holds the runs in all/ and mine/, as run.sh writes
// them with OUT=docs/performance/data/all and OUT=docs/performance/data/mine.
package main

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

func main() {
	results := flag.String("results", "docs/performance/data", "directory holding the all/ and mine/ runs")
	out := flag.String("out", "docs/performance", "directory to write the charts to")
	flag.Parse()
	if err := run(*results, *out); err != nil {
		log.Fatal(err)
	}
}

// step is one line of a run's results.csv: its numeric columns by name.
type step map[string]float64

func run(results, out string) error {
	all, err := readSteps(filepath.Join(results, "all", "results.csv"))
	if err != nil {
		return err
	}
	mine, err := readSteps(filepath.Join(results, "mine", "results.csv"))
	if err != nil {
		return err
	}
	env, err := readEnv(filepath.Join(results, "all", "env.txt"))
	if err != nil {
		return err
	}
	most := all[len(all)-1]["clients"]
	detail := filepath.Join(results, "all", fmt.Sprintf("all-%.0f", most))
	probe, err := probeHistogram(filepath.Join(detail, "probe-summary.json"))
	if err != nil {
		return err
	}
	loaded, err := readHistogram(filepath.Join(detail, "histogram.csv"))
	if err != nil {
		return err
	}
	samples, err := readSamples(filepath.Join(detail, "samples.csv"))
	if err != nil {
		return err
	}

	k6, _, _ := strings.Cut(env["k6"], " (") // without its Go version and platform
	machine := fmt.Sprintf("Measured on one machine: %s; PostgreSQL %s; %s.", env["cpu"], env["postgres"], k6)
	charts := map[string][]byte{
		"latency.svg":        latencyChart(all, mine, machine),
		"db-connections.svg": connectionsChart(all, mine, machine),
		"cpu.svg":            cpuChart(all, mine, machine),
		"memory.svg":         memoryChart(all, mine, machine),
		"histogram.svg":      histogramChart(probe, loaded, most, machine),
		"connect.svg":        connectChart(samples, most, machine),
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	for name, svg := range charts {
		if err := os.WriteFile(filepath.Join(out, name), svg, 0o644); err != nil {
			return err
		}
	}
	return nil
}

// column returns the points (clients, name) of steps.
func column(steps []step, name string) [][2]float64 {
	points := make([][2]float64, len(steps))
	for i, s := range steps {
		points[i] = [2]float64{s["clients"], s[name]}
	}
	return points
}

// clientsScale returns a logarithmic scale for numbers of clients from
// steps over the chart's width, and ticks at each step.
func clientsScale(c *chart, steps []step) (scale, []float64) {
	var ticks []float64
	for _, s := range steps {
		ticks = append(ticks, s["clients"])
	}
	return scale{d0: ticks[0], d1: ticks[len(ticks)-1], r0: c.left, r1: c.right, log: true}, ticks
}

const clientsTitle = "clients, one stream each"

func latencyChart(all, mine []step, machine string) []byte {
	c := newChart(760, 440, 72, 200,
		"Latency from commit to browser",
		"all: every client gets every row, 2 rows/s. mine: each client gets only its own rows, 1,000 rows/s.",
		machine+"\nall: from 10 extra lightly loaded clients; mine: from all clients. k6 times in whole milliseconds.")
	xs, xticks := clientsScale(c, all)
	ys := scale{d0: 0.5, d1: 2000, r0: c.bottom, r1: c.top, log: true}
	c.yAxis(ys, []float64{1, 10, 100, 1000}, func(v float64) string { return thousands(v) + " ms" })
	c.xAxis(xs, c.bottom, xticks, count, clientsTitle)
	c.line(xs, ys, series{column(all, "p99_ms"), "muted", "all, p99 seen by the busy k6"})
	c.line(xs, ys, series{column(all, "probe_p99_ms"), "s1", "all, p99"})
	c.line(xs, ys, series{column(all, "probe_p50_ms"), "s2", "all, median"})
	c.line(xs, ys, series{column(mine, "p99_ms"), "s3", "mine, p99"})
	return c.svg("Latency from commit to browser by number of clients")
}

func connectionsChart(all, mine []step, machine string) []byte {
	c := newChart(760, 400, 72, 200,
		"PostgreSQL connections",
		"One replication connection and four for clients' first rows, however many clients: on both channels.",
		machine)
	xs, xticks := clientsScale(c, all)
	ys := scale{d0: 0, d1: 20, r0: c.bottom, r1: c.top}
	c.yAxis(ys, ticks(ys.d1), func(v float64) string { return fmt.Sprintf("%.0f", v) })
	c.xAxis(xs, c.bottom, xticks, count, clientsTitle)
	most := slices.Max([]float64{all[len(all)-1]["db_connections"], mine[len(mine)-1]["db_connections"]})
	c.line(xs, ys, series{column(all, "db_connections"), "s1", fmt.Sprintf("%.0f connections", most)})
	return c.svg("PostgreSQL connections by number of clients")
}

func cpuChart(all, mine []step, machine string) []byte {
	c := newChart(760, 400, 72, 200,
		"pgcurrent's CPU use",
		"Share of one core while rows were written, of 24 available.",
		machine)
	xs, xticks := clientsScale(c, all)
	ys := scale{d0: 0, d1: 200, r0: c.bottom, r1: c.top}
	c.yAxis(ys, ticks(ys.d1), func(v float64) string { return fmt.Sprintf("%.0f%%", v) })
	c.xAxis(xs, c.bottom, xticks, count, clientsTitle)
	c.line(xs, ys, series{column(all, "pgcurrent_cpu_pct"), "s1", "all, 2 rows/s"})
	c.line(xs, ys, series{column(mine, "pgcurrent_cpu_pct"), "s3", "mine, 1,000 rows/s"})
	return c.svg("pgcurrent's CPU use by number of clients")
}

func memoryChart(all, mine []step, machine string) []byte {
	c := newChart(760, 400, 72, 200,
		"pgcurrent's memory",
		"Most resident memory during each step.",
		machine)
	first, last := all[0], all[len(all)-1]
	xs := scale{d0: 0, d1: last["clients"], r0: c.left, r1: c.right}
	ys := scale{d0: 0, d1: niceCeil(last["pgcurrent_mb"]), r0: c.bottom, r1: c.top}
	c.yAxis(ys, ticks(ys.d1), func(v float64) string { return thousands(v) + " MB" })
	c.xAxis(xs, c.bottom, []float64{0, xs.d1 / 4, xs.d1 / 2, 3 * xs.d1 / 4, xs.d1}, count, clientsTitle)
	c.legend(c.left, 72, []series{{class: "s1", label: "all"}, {class: "s3", label: "mine"}})
	c.line(xs, ys, series{column(all, "pgcurrent_mb"), "s1", ""})
	c.line(xs, ys, series{column(mine, "pgcurrent_mb"), "s3", ""})
	perStream := (last["pgcurrent_mb"] - first["pgcurrent_mb"]) * 1024 / (last["clients"] - first["clients"])
	c.text(xs.at(last["clients"])+10, ys.at(last["pgcurrent_mb"])+4, fmt.Sprintf("about %.0f KB per stream", perStream), "label", "start")
	return c.svg("pgcurrent's memory by number of clients")
}

// bounds are the upper bounds, in milliseconds, of the latency buckets of
// loadtest/stream.js, and +Inf for the last.
var bounds = []float64{1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000, math.Inf(1)}

func histogramChart(probe, loaded map[float64]float64, clients float64, machine string) []byte {
	c := newChart(760, 420, 72, 24,
		fmt.Sprintf("How late changes arrived, %s clients on all", thousands(clients)),
		"Share of changes by milliseconds from commit to browser.",
		machine+"\nThe busy k6 read all the streams but the probe's: its own delay in reading adds to pgcurrent's.")
	first, last := len(bounds), 0
	for i, b := range bounds {
		if probe[b] > 0 || loaded[b] > 0 {
			first, last = min(first, i), max(last, i)
		}
	}
	shares := func(h map[float64]float64) []float64 {
		var total float64
		for _, n := range h {
			total += n
		}
		s := make([]float64, len(bounds))
		for i, b := range bounds {
			if total > 0 {
				s[i] = 100 * h[b] / total
			}
		}
		return s
	}
	p, l := shares(probe), shares(loaded)
	top := niceCeil(slices.Max(append(slices.Clone(p), l...)))
	ys := scale{d0: 0, d1: top, r0: c.bottom, r1: c.top}
	c.yAxis(ys, ticks(top), func(v float64) string { return fmt.Sprintf("%.0f%%", v) })
	c.hline(c.left, c.right, c.bottom, "axis")
	c.legend(c.left, 72, []series{{class: "s1", label: "10 probe clients"}, {class: "muted", label: "busy k6"}})
	n := last - first + 1
	band := (c.right - c.left) / float64(n)
	const width = 20
	for i := first; i <= last; i++ {
		mid := c.left + band*(float64(i-first)+0.5)
		c.bar(mid-width-1, width, c.bottom, ys.at(p[i]), "f1")
		c.bar(mid+1, width, c.bottom, ys.at(l[i]), "fmuted")
		c.text(mid, c.bottom+18, bucketLabel(i), "tick", "middle")
	}
	c.text((c.left+c.right)/2, c.bottom+36, "milliseconds", "", "middle")
	return c.svg("Histogram of latency from commit to browser")
}

// bucketLabel names bucket i of bounds by its range.
func bucketLabel(i int) string {
	if i == 0 {
		return fmt.Sprintf("≤%s", thousands(bounds[0]))
	}
	if math.IsInf(bounds[i], 1) {
		return fmt.Sprintf(">%s", thousands(bounds[i-1]))
	}
	return fmt.Sprintf("%s–%s", thousands(bounds[i-1]), thousands(bounds[i]))
}

func connectChart(samples []sample, clients float64, machine string) []byte {
	c := newChart(760, 460, 72, 24,
		fmt.Sprintf("%s clients connecting at once", thousands(clients)),
		"Each second, the streams open to pgcurrent and its connections to PostgreSQL; 2 rows/s once all were open.",
		machine)
	xs := scale{d0: 0, d1: samples[len(samples)-1].t, r0: c.left, r1: c.right}
	var xticks []float64
	for t := 0.0; t <= xs.d1; t += 10 {
		xticks = append(xticks, t)
	}
	gap := 64.0
	mid := (c.top + c.bottom) / 2
	panels := []struct {
		title  string
		top    float64
		bottom float64
		max    float64
		format func(float64) string
		value  func(sample) float64
	}{
		{"Open streams", c.top, mid - gap/2, niceCeil(clients), count, func(s sample) float64 { return s.streams }},
		{"PostgreSQL connections", mid + gap/2, c.bottom, 10, func(v float64) string { return fmt.Sprintf("%.0f", v) }, func(s sample) float64 { return s.connections }},
	}
	for _, p := range panels {
		ys := scale{d0: 0, d1: p.max, r0: p.bottom, r1: p.top}
		c.text(c.left, p.top-10, p.title, "label", "start")
		c.yAxis(ys, []float64{0, p.max / 2, p.max}, p.format)
		c.hline(c.left, c.right, p.bottom, "axis")
		var points [][2]float64
		for _, s := range samples {
			points = append(points, [2]float64{s.t, p.value(s)})
		}
		c.path(xs, ys, points, "s1")
		if p.title == "Open streams" {
			open, at := openedBy(samples)
			c.text(xs.at(at)+10, ys.at(open)+18, fmt.Sprintf("%s open within %.0f s", thousands(open), at), "label", "start")
		}
	}
	for _, t := range xticks {
		c.text(xs.at(t), c.bottom+18, fmt.Sprintf("%.0f s", t), "tick", "middle")
	}
	return c.svg("Streams open and PostgreSQL connections over time while clients connect")
}

// openedBy returns the most streams open in samples, and the first time
// they were.
func openedBy(samples []sample) (open, at float64) {
	for _, s := range samples {
		if s.streams > open {
			open, at = s.streams, s.t
		}
	}
	return open, at
}

// niceCeil rounds v up to the next of a few round multiples of a power of
// ten, for the top of an axis.
func niceCeil(v float64) float64 {
	if v <= 0 {
		return 1
	}
	p := math.Pow(10, math.Floor(math.Log10(v)))
	for _, m := range []float64{1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10} {
		if v <= m*p*(1+1e-9) {
			return m * p
		}
	}
	return 10 * p
}

// ticks returns 0 and four or five more evenly spaced ticks up to top,
// whichever spacing is the rounder: 1, 2, 2.5 or 5 times a power of ten.
func ticks(top float64) []float64 {
	best, bestN := math.Inf(1), 4
	for _, n := range []int{4, 5, 6} {
		step := top / float64(n)
		p := math.Pow(10, math.Floor(math.Log10(step)))
		for i, m := range []float64{1, 2, 2.5, 5, 10} {
			if math.Abs(step-m*p) < 1e-9*step && float64(i) < best {
				best, bestN = float64(i), n
			}
		}
	}
	t := make([]float64, bestN+1)
	for i := range t {
		t[i] = top * float64(i) / float64(bestN)
	}
	return t
}

func readSteps(path string) ([]step, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	rows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if len(rows) < 2 {
		return nil, fmt.Errorf("%s: no results", path)
	}
	var steps []step
	for _, row := range rows[1:] {
		s := step{}
		for i, name := range rows[0] {
			if v, err := strconv.ParseFloat(row[i], 64); err == nil {
				s[name] = v
			}
		}
		steps = append(steps, s)
	}
	return steps, nil
}

// readEnv reads run.sh's env.txt: lines of "name: value", except the Go
// version's.
func readEnv(path string) (map[string]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	env := map[string]string{}
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		if name, value, ok := strings.Cut(sc.Text(), ": "); ok {
			env[name] = value
		}
	}
	return env, sc.Err()
}

// readHistogram reads a histogram.csv: lines of a bucket's upper bound
// ("inf" for the last) and its count.
func readHistogram(path string) (map[float64]float64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	rows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	h := map[float64]float64{}
	for _, row := range rows {
		if len(row) != 2 {
			return nil, fmt.Errorf("%s: line %q is not a bound and a count", path, row)
		}
		bound, err := strconv.ParseFloat(row[0], 64) // "inf" parses as +Inf
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		n, err := strconv.ParseFloat(row[1], 64)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		h[bound] = n
	}
	return h, nil
}

// probeHistogram reads the latency buckets from a k6 summary export.
func probeHistogram(path string) (map[float64]float64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var summary struct {
		Metrics map[string]struct {
			Count float64 `json:"count"`
		} `json:"metrics"`
	}
	if err := json.Unmarshal(data, &summary); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	h := map[float64]float64{}
	for name, m := range summary.Metrics {
		switch {
		case name == "latency_over":
			h[math.Inf(1)] = m.Count
		case strings.HasPrefix(name, "latency_le_"):
			bound, err := strconv.ParseFloat(strings.TrimSuffix(strings.TrimPrefix(name, "latency_le_"), "ms"), 64)
			if err != nil {
				return nil, fmt.Errorf("%s: metric %s: %w", path, name, err)
			}
			h[bound] = m.Count
		}
	}
	return h, nil
}

// sample is one line of a samples.csv, t seconds after the first.
type sample struct {
	t, streams, connections float64
}

// readSamples reads a samples.csv up to its last line with the most streams
// open: after it, the clients were being stopped.
func readSamples(path string) ([]sample, error) {
	steps, err := readSteps(path)
	if err != nil {
		return nil, err
	}
	var samples []sample
	end, most := 0, 0.0
	for i, s := range steps {
		samples = append(samples, sample{t: s["time"] - steps[0]["time"], streams: s["streams"], connections: s["db_connections"]})
		if s["streams"] >= most {
			end, most = i, s["streams"]
		}
	}
	if most == 0 {
		return nil, errors.New(path + ": no streams")
	}
	return samples[:end+1], nil
}
