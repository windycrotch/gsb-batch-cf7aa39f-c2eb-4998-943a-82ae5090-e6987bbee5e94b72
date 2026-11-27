// verify-png opens a rendered PNG and fails (non-zero exit) unless every
// pixel inside the declared image rectangle is fully opaque (i.e. the render
// covered every pixel and no blank area was left behind).
package main

import (
	"fmt"
	"image/png"
	"os"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintf(os.Stderr, "usage: verify-png <file.png> <expected-pixel-count>\n")
		os.Exit(2)
	}

	var expected int
	if _, err := fmt.Sscanf(os.Args[2], "%d", &expected); err != nil {
		fmt.Fprintf(os.Stderr, "invalid pixel count %q: %s\n", os.Args[2], err)
		os.Exit(2)
	}

	f, err := os.Open(os.Args[1])
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot open %s: %s\n", os.Args[1], err)
		os.Exit(1)
	}
	defer f.Close()

	img, err := png.Decode(f)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot decode PNG: %s\n", err)
		os.Exit(1)
	}

	bounds := img.Bounds()
	missing := 0
	opaque := 0
	for y := bounds.Min.Y; y < bounds.Max.Y; y++ {
		for x := bounds.Min.X; x < bounds.Max.X; x++ {
			r, g, b, a := img.At(x, y).RGBA()
			if a != 0xffff {
				missing++
				continue
			}
			opaque++
			_ = r
			_ = g
			_ = b
		}
	}

	total := bounds.Dx() * bounds.Dy()
	fmt.Printf("%s: %dx%d, %d pixels, %d fully covered, %d missing/transparent\n",
		os.Args[1], bounds.Dx(), bounds.Dy(), total, opaque, missing)

	if expected != 0 && total != expected {
		fmt.Fprintf(os.Stderr, "FAIL: image has %d pixels, expected %d\n", total, expected)
		os.Exit(1)
	}
	if missing != 0 {
		fmt.Fprintf(os.Stderr, "FAIL: %d pixels were not rendered\n", missing)
		os.Exit(1)
	}
	fmt.Println("PASS: full pixel coverage")
}
