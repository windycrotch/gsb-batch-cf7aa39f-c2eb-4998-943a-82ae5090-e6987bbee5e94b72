package main

import (
	"image"
	"testing"
)

// TestBuildPatchesDisjointAndComplete is the structural guarantee behind
// "the same pixel must never be owned by two live agents": the initial
// partition covers the whole image exactly once, with no gaps or overlaps.
func TestBuildPatchesDisjointAndComplete(t *testing.T) {
	const width, height = 250, 80
	agents := []*AgentConn{
		{URL: "a", Cores: 4},
		{URL: "b", Cores: 2},
		{URL: "c", Cores: 1},
	}

	patches := buildPatches(width, height, agents)
	if len(patches) != len(agents) {
		t.Fatalf("expected %d patches, got %d", len(agents), len(patches))
	}

	covered := make([]bool, width*height)
	prevX1 := 0
	for i, p := range patches {
		// Bounds must obey x0 <= x < x1 and y0 <= y < y1.
		if p.Y0 != 0 || p.Y1 != height {
			t.Fatalf("patch %d must span all rows, got y=[%d,%d)", i, p.Y0, p.Y1)
		}
		if p.X0 != prevX1 {
			t.Fatalf("patch %d leaves a gap/overlap at x=%d (previous ended %d)", i, p.X0, prevX1)
		}
		if !(p.X0 < p.X1) {
			t.Fatalf("patch %d has empty/negative width: [%d,%d)", i, p.X0, p.X1)
		}
		for x := p.X0; x < p.X1; x++ {
			for y := p.Y0; y < p.Y1; y++ {
				idx := y*width + x
				if covered[idx] {
					t.Fatalf("pixel (%d,%d) owned by two patches", x, y)
				}
				covered[idx] = true
			}
		}
		prevX1 = p.X1
	}

	if prevX1 != width {
		t.Fatalf("patches end at x=%d, expected full width %d", prevX1, width)
	}
	for idx, ok := range covered {
		if !ok {
			t.Fatalf("pixel index %d was never assigned to any patch", idx)
		}
	}
}

// TestBuildPatchesNarrowImage ensures more agents than columns cannot create
// a zero-width patch or an infinite reassignment loop.
func TestBuildPatchesNarrowImage(t *testing.T) {
	const width, height = 2, 4
	agents := []*AgentConn{
		{URL: "a", Cores: 1},
		{URL: "b", Cores: 1},
		{URL: "c", Cores: 1},
	}
	patches := buildPatches(width, height, agents)
	seen := 0
	for _, p := range patches {
		if p.X1 <= p.X0 {
			t.Fatalf("non-positive-width patch: %+v", p)
		}
		seen += p.X1 - p.X0
	}
	if seen != width {
		t.Fatalf("covered %d columns, expected %d", seen, width)
	}
}

// TestPatchContains documents the [x0,y0,x1,y1] half-open semantics.
func TestPatchContains(t *testing.T) {
	p := &Patch{X0: 10, Y0: 0, X1: 20, Y1: 5}
	cases := []struct {
		x, y int
		want bool
	}{
		{10, 0, true},  // lower bounds are inclusive
		{19, 4, true},  // upper-inside is included
		{20, 0, false}, // x1 is exclusive
		{10, 5, false}, // y1 is exclusive
		{9, 0, false},
		{0, 0, false},
	}
	for _, c := range cases {
		if got := p.contains(c.x, c.y); got != c.want {
			t.Errorf("contains(%d,%d) = %v, want %v", c.x, c.y, got, c.want)
		}
	}
	if p.PixelCount() != 10*5 {
		t.Errorf("PixelCount = %d, want %d", p.PixelCount(), 10*5)
	}
}

// TestCoverageBookkeeping mirrors the orchestrator's first-write-wins rule:
// a reassigned render may re-send pixels, but the final image keeps exactly
// one value per pixel and reports full coverage only when every cell is set.
func TestCoverageBookkeeping(t *testing.T) {
	const width, height = 4, 3
	total := width * height
	img := image.NewRGBA(image.Rect(0, 0, width, height))
	covered := make([]bool, total)
	coveredCount := 0
	skipped := 0

	write := func(x, y int) {
		idx := y*width + x
		if covered[idx] {
			skipped++
			return
		}
		covered[idx] = true
		coveredCount++
		img.Set(x, y, image.White)
	}

	// First render writes a partial strip, then a reassigned render rewrites
	// the whole strip (including already-covered pixels) and finishes it.
	for x := 0; x < 2; x++ {
		for y := 0; y < height; y++ {
			write(x, y)
		}
	}
	for x := 0; x < 2; x++ {
		for y := 0; y < height; y++ {
			write(x, y) // duplicate delivery after reassignment
		}
	}
	for x := 2; x < width; x++ {
		for y := 0; y < height; y++ {
			write(x, y)
		}
	}

	if coveredCount != total {
		t.Fatalf("covered %d of %d pixels", coveredCount, total)
	}
	if skipped != 2*height {
		t.Fatalf("expected %d skipped duplicate writes, got %d", 2*height, skipped)
	}
	// Every pixel must be opaque (no blank/unrendered cell).
	for y := 0; y < height; y++ {
		for x := 0; x < width; x++ {
			if _, _, _, a := img.At(x, y).RGBA(); a != 0xffff {
				t.Fatalf("pixel (%d,%d) not rendered", x, y)
			}
		}
	}
}
