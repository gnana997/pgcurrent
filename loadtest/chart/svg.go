package main

import (
	"fmt"
	"html"
	"math"
	"strings"
)

// style is every chart's stylesheet: light colors, and dark ones for
// viewers who prefer them (GitHub passes the preference to SVG images).
const style = `
text { font-family: system-ui, -apple-system, "Segoe UI", sans-serif; fill: #666666; font-size: 12px; }
.bg { fill: #ffffff; }
.title { fill: #191919; font-size: 16px; font-weight: 600; }
.subtitle { font-size: 13px; }
.label { fill: #191919; }
.tick { font-variant-numeric: tabular-nums; }
.grid { stroke: #e7e7e7; stroke-width: 1; }
.axis { stroke: #c2c2c2; stroke-width: 1; }
.line { fill: none; stroke-width: 2; stroke-linejoin: round; stroke-linecap: round; }
.dot { stroke: #ffffff; stroke-width: 2; }
.s1 { stroke: #257de0; } .f1 { fill: #257de0; }
.s2 { stroke: #f47230; } .f2 { fill: #f47230; }
.s3 { stroke: #00b894; } .f3 { fill: #00b894; }
.muted { stroke: #666666; stroke-width: 1.5; } .fmuted { fill: #666666; }
@media (prefers-color-scheme: dark) {
  text { fill: #9c9c9c; }
  .bg { fill: #191919; }
  .title, .label { fill: #efefef; }
  .grid { stroke: #303030; }
  .axis { stroke: #474747; }
  .dot { stroke: #191919; }
  .s1 { stroke: #338ced; } .f1 { fill: #338ced; }
  .s2 { stroke: #e76624; } .f2 { fill: #e76624; }
  .s3 { stroke: #00a888; } .f3 { fill: #00a888; }
  .muted { stroke: #9c9c9c; } .fmuted { fill: #9c9c9c; }
}
`

// scale maps a domain of values onto a range of pixels, linearly or, if
// log is set, logarithmically (the domain must then be positive).
type scale struct {
	d0, d1 float64
	r0, r1 float64
	log    bool
}

func (s scale) at(v float64) float64 {
	d0, d1 := s.d0, s.d1
	if s.log {
		v, d0, d1 = math.Log10(v), math.Log10(d0), math.Log10(d1)
	}
	return s.r0 + (v-d0)/(d1-d0)*(s.r1-s.r0)
}

// series is one line of a chart: its points, the class that colors it
// (s1, s2, s3 or muted), and the label at its end, if any.
type series struct {
	points [][2]float64
	class  string
	label  string
}

// chart is an SVG drawing with a title, a subtitle, a note at its foot,
// and a plot area between them.
type chart struct {
	b                        strings.Builder
	width, height            float64
	left, right, top, bottom float64 // the plot area's edges
}

// newChart returns a chart of the given size with its title, subtitle and
// note drawn, and a plot area inside the margins. The subtitle and note
// may have several lines, separated by newlines.
func newChart(width, height, marginLeft, marginRight float64, title, subtitle, note string) *chart {
	sub := strings.Split(subtitle, "\n")
	notes := strings.Split(note, "\n")
	c := &chart{
		width: width, height: height,
		left: marginLeft, right: width - marginRight,
		top:    66 + lineHeight*float64(len(sub)),
		bottom: height - 60 - lineHeight*float64(len(notes)),
	}
	c.rect(0, 0, width, height, "bg", 8)
	c.text(16, 28, title, "title", "start")
	for i, line := range sub {
		c.text(16, 50+lineHeight*float64(i), line, "subtitle", "start")
	}
	for i, line := range notes {
		c.text(16, height-14-lineHeight*float64(len(notes)-1-i), line, "", "start")
	}
	return c
}

// lineHeight is the distance between lines of a subtitle or note.
const lineHeight = 18

func (c *chart) text(x, y float64, s, class, anchor string) {
	fmt.Fprintf(&c.b, `<text x="%.1f" y="%.1f" text-anchor="%s"`, x, y, anchor)
	if class != "" {
		fmt.Fprintf(&c.b, ` class="%s"`, class)
	}
	fmt.Fprintf(&c.b, ">%s</text>\n", html.EscapeString(s))
}

func (c *chart) rect(x, y, w, h float64, class string, radius float64) {
	fmt.Fprintf(&c.b, `<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="%.1f" class="%s"/>`+"\n", x, y, w, h, radius, class)
}

func (c *chart) hline(x0, x1, y float64, class string) {
	fmt.Fprintf(&c.b, `<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" class="%s"/>`+"\n", x0, y, x1, y, class)
}

// yAxis draws a gridline and a label for each tick, between top and
// bottom: the plot area's, or a panel's.
func (c *chart) yAxis(ys scale, ticks []float64, format func(float64) string) {
	for _, t := range ticks {
		y := ys.at(t)
		c.hline(c.left, c.right, y, "grid")
		c.text(c.left-8, y+4, format(t), "tick", "end")
	}
}

// xAxis draws the baseline at y and a label below it for each tick.
func (c *chart) xAxis(xs scale, y float64, ticks []float64, format func(float64) string, title string) {
	c.hline(c.left, c.right, y, "axis")
	for _, t := range ticks {
		c.text(xs.at(t), y+18, format(t), "tick", "middle")
	}
	if title != "" {
		c.text((c.left+c.right)/2, y+36, title, "", "middle")
	}
}

// path draws a line through points, colored by class.
func (c *chart) path(xs, ys scale, points [][2]float64, class string) {
	var d strings.Builder
	for i, p := range points {
		cmd := "L"
		if i == 0 {
			cmd = "M"
		}
		fmt.Fprintf(&d, "%s%.1f %.1f ", cmd, xs.at(p[0]), ys.at(p[1]))
	}
	fmt.Fprintf(&c.b, `<path d="%s" class="line %s"/>`+"\n", strings.TrimSpace(d.String()), class)
}

// line draws s with a dot on each point, and its label beside its last.
func (c *chart) line(xs, ys scale, s series) {
	c.path(xs, ys, s.points, s.class)
	for _, p := range s.points {
		fmt.Fprintf(&c.b, `<circle cx="%.1f" cy="%.1f" r="4" class="dot f%s"/>`+"\n",
			xs.at(p[0]), ys.at(p[1]), strings.TrimPrefix(s.class, "s"))
	}
	if s.label != "" && len(s.points) > 0 {
		last := s.points[len(s.points)-1]
		c.text(xs.at(last[0])+10, ys.at(last[1])+4, s.label, "label", "start")
	}
}

// bar draws a column from the baseline at y0 up to y1, its top corners
// rounded.
func (c *chart) bar(x, width, y0, y1 float64, class string) {
	h := y0 - y1
	if h <= 0 {
		return
	}
	r := math.Min(4, math.Min(h, width/2))
	fmt.Fprintf(&c.b, `<path d="M%.1f %.1f V%.1f Q%.1f %.1f %.1f %.1f H%.1f Q%.1f %.1f %.1f %.1f V%.1f Z" class="%s"/>`+"\n",
		x, y0, y1+r, x, y1, x+r, y1, x+width-r, x+width, y1, x+width, y1+r, y0, class)
}

// legend draws a key for each series in a row, starting at x, y.
func (c *chart) legend(x, y float64, entries []series) {
	for _, e := range entries {
		fmt.Fprintf(&c.b, `<rect x="%.1f" y="%.1f" width="12" height="12" rx="3" class="f%s"/>`+"\n",
			x, y-10, strings.TrimPrefix(e.class, "s"))
		c.text(x+18, y, e.label, "label", "start")
		x += 18 + 7.2*float64(len(e.label)) + 24
	}
}

// svg returns the finished drawing.
func (c *chart) svg(desc string) []byte {
	return fmt.Appendf(nil, `<svg xmlns="http://www.w3.org/2000/svg" width="%.0f" height="%.0f" viewBox="0 0 %.0f %.0f" role="img">
<title>%s</title>
<style>%s</style>
%s</svg>
`, c.width, c.height, c.width, c.height, html.EscapeString(desc), style, c.b.String())
}

// count formats n as an axis label: in full under 1,000, else in
// thousands (5K, 20K).
func count(n float64) string {
	if n < 1000 {
		return fmt.Sprintf("%.0f", n)
	}
	return fmt.Sprintf("%.0fK", n/1000)
}

// thousands formats n with thousands separators, as 20,000.
func thousands(n float64) string {
	s := fmt.Sprintf("%.0f", n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}
