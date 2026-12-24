package main

import (
	"math"
	"slices"
	"testing"
)

func TestScale(t *testing.T) {
	lin := scale{d0: 0, d1: 100, r0: 300, r1: 100}
	log := scale{d0: 1, d1: 1000, r0: 0, r1: 300, log: true}
	for _, tc := range []struct {
		s    scale
		v    float64
		want float64
	}{
		{lin, 0, 300}, {lin, 50, 200}, {lin, 100, 100},
		{log, 1, 0}, {log, 10, 100}, {log, 1000, 300},
	} {
		if got := tc.s.at(tc.v); math.Abs(got-tc.want) > 1e-9 {
			t.Errorf("%+v.at(%v) = %v, want %v", tc.s, tc.v, got, tc.want)
		}
	}
}

func TestNiceCeil(t *testing.T) {
	for v, want := range map[float64]float64{
		0: 1, 5: 5, 45.3: 50, 1069: 1200, 1200: 1200, 20010: 25000, 0.9: 1,
	} {
		if got := niceCeil(v); math.Abs(got-want) > 1e-9*want {
			t.Errorf("niceCeil(%v) = %v, want %v", v, got, want)
		}
	}
}

func TestTicks(t *testing.T) {
	for top, want := range map[float64][]float64{
		20:   {0, 5, 10, 15, 20},
		50:   {0, 10, 20, 30, 40, 50},
		200:  {0, 50, 100, 150, 200},
		1200: {0, 200, 400, 600, 800, 1000, 1200},
	} {
		if got := ticks(top); !slices.Equal(got, want) {
			t.Errorf("ticks(%v) = %v, want %v", top, got, want)
		}
	}
}

func TestLabels(t *testing.T) {
	for _, tc := range []struct{ got, want string }{
		{bucketLabel(0), "≤1"},
		{bucketLabel(3), "5–10"},
		{bucketLabel(10), "1,000–2,000"},
		{bucketLabel(len(bounds) - 1), ">10,000"},
		{count(100), "100"},
		{count(20000), "20K"},
		{thousands(20010), "20,010"},
		{thousands(999), "999"},
	} {
		if tc.got != tc.want {
			t.Errorf("got %q, want %q", tc.got, tc.want)
		}
	}
}
