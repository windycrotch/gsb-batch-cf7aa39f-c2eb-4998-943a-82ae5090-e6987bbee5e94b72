package canvas

import (
	"fmt"
	"image"
	"image/color/palette"
	"image/draw"
	"image/gif"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// GIFOptions holds configuration options for recording and encoding animated GIFs.
type GIFOptions struct {
	// Delay is the frame delay in 100ths of a second (10ms units).
	// If 0, delay is automatically calculated based on the canvas FrameRate (e.g. 60fps -> 2, 30fps -> 3).
	Delay int
	// LoopCount specifies the number of animation loops. 0 means infinite loop (default).
	LoopCount int
	// Dither enables Floyd-Steinberg dithering when converting RGBA frames to paletted images.
	// Default is true.
	Dither *bool
	// OnComplete is an optional callback invoked when this recording's GIF
	// encoding finishes. It is captured per recording when recording starts,
	// so overlapping recordings each report through their own callback with
	// their own path and error. It may be called from a background goroutine.
	OnComplete func(path string, err error)
}

// gifRecording is a single, self-contained recording session. Every field that
// identifies the result (path, options, collected frames) lives on the session
// so that overlapping or back-to-back recordings can never observe or
// contaminate one another.
type gifRecording struct {
	path   string
	target int
	opts   *GIFOptions
	frames []*image.RGBA
	// lastFrame is the most recently accepted frame. It is used to suppress
	// duplicate captures of an unchanged canvas (e.g. repeated redraws while
	// the animation loop is paused).
	lastFrame *image.RGBA
}

func (rec *gifRecording) full() bool {
	return len(rec.frames) >= rec.target
}

// gifRecorder owns the currently active recording session. Only one session
// collects frames at a time; starting a new one abandons the previous session
// together with whatever it had collected but not yet exported.
type gifRecorder struct {
	mu        sync.Mutex
	current   *gifRecording
	frameRate int
}

func newGIFRecorder(frameRate int) *gifRecorder {
	return &gifRecorder{
		frameRate: frameRate,
	}
}

// start begins a new recording session. Any in-progress session is discarded
// so that its frames are never counted towards the new recording.
func (r *gifRecorder) start(path string, frames int, opts *GIFOptions) {
	if frames < 1 {
		frames = 1
	}

	// Snapshot the options so later mutation of the caller's struct (for
	// example swapping OnComplete for a second recording) cannot change which
	// callback a session reports through.
	var optsCopy *GIFOptions
	if opts != nil {
		c := *opts
		optsCopy = &c
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.current = &gifRecording{
		path:   path,
		target: frames,
		opts:   optsCopy,
		frames: make([]*image.RGBA, 0, frames),
	}
}

func (r *gifRecorder) isRecording() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.current != nil
}

// capture offers the currently rendered context image to the active session.
// A frame only advances the session when it differs from the previously
// captured frame, so redrawing an unchanged canvas (for instance a single
// Redraw while paused) neither inflates the frame count nor adds duplicates.
// When the session reaches its target it is detached from the recorder and
// encoded in the background.
func (r *gifRecorder) capture(ctx *Context) {
	src := ctx.Image().(*image.RGBA)

	r.mu.Lock()
	rec := r.current
	if rec == nil {
		r.mu.Unlock()
		return
	}
	if framesEqual(rec.lastFrame, src) {
		// Same pixels as the last accepted frame: not a new displayed frame.
		r.mu.Unlock()
		return
	}

	frameCopy := cloneRGBA(src)
	rec.frames = append(rec.frames, frameCopy)
	rec.lastFrame = frameCopy

	if !rec.full() {
		r.mu.Unlock()
		return
	}

	// The session is complete, so it is no longer collecting frames even
	// though the file is still being written.
	r.current = nil
	captured := rec.frames
	rec.frames = nil
	rec.lastFrame = nil
	path := rec.path
	opts := rec.opts
	frameRate := r.frameRate
	r.mu.Unlock()

	go func() {
		err := saveCapturedFramesAsGIF(path, captured, frameRate, opts)
		// The callback is bound to this session's own path and options, so
		// notifications from concurrent recordings remain distinguishable.
		if opts != nil && opts.OnComplete != nil {
			opts.OnComplete(path, err)
		}
	}()
}

// cloneRGBA returns a deep copy of src's pixel buffer.
func cloneRGBA(src *image.RGBA) *image.RGBA {
	dst := image.NewRGBA(src.Bounds())
	copy(dst.Pix, src.Pix)
	return dst
}

// framesEqual reports whether a and b describe exactly the same image.
func framesEqual(a, b *image.RGBA) bool {
	if a == nil || b == nil {
		return false
	}
	if a.Bounds() != b.Bounds() {
		return false
	}
	if len(a.Pix) != len(b.Pix) {
		return false
	}
	for i := range a.Pix {
		if a.Pix[i] != b.Pix[i] {
			return false
		}
	}
	return true
}

func saveCapturedFramesAsGIF(path string, frames []*image.RGBA, frameRate int, opts *GIFOptions) error {
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return fmt.Errorf("failed to create directory %s: %w", dir, err)
		}
	}

	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("failed to create GIF file %s: %w", path, err)
	}
	defer f.Close()

	images := make([]image.Image, len(frames))
	for i, frame := range frames {
		images[i] = frame
	}

	delay := 2
	if frameRate > 0 {
		delay = 100 / frameRate
		if delay < 1 {
			delay = 1
		}
	}
	if opts != nil && opts.Delay > 0 {
		delay = opts.Delay
	}

	return EncodeGIF(f, images, opts, delay)
}

// EncodeGIF encodes a slice of image.Image into an animated GIF written to w.
func EncodeGIF(w io.Writer, images []image.Image, opts *GIFOptions, defaultDelay ...int) error {
	if len(images) == 0 {
		return fmt.Errorf("no frames provided for GIF encoding")
	}

	delayVal := 3
	if len(defaultDelay) > 0 && defaultDelay[0] > 0 {
		delayVal = defaultDelay[0]
	}
	if opts != nil && opts.Delay > 0 {
		delayVal = opts.Delay
	}

	loopCount := 0
	if opts != nil {
		loopCount = opts.LoopCount
	}

	dither := true
	if opts != nil && opts.Dither != nil {
		dither = *opts.Dither
	}

	palettedFrames := make([]*image.Paletted, len(images))
	delays := make([]int, len(images))

	for i, img := range images {
		palettedFrames[i] = ImageToPaletted(img, dither)
		delays[i] = delayVal
	}

	anim := &gif.GIF{
		Image:     palettedFrames,
		Delay:     delays,
		LoopCount: loopCount,
	}

	return gif.EncodeAll(w, anim)
}

// SaveGIF saves a sequence of images as an animated GIF file.
func SaveGIF(path string, images []image.Image, opts *GIFOptions) error {
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return fmt.Errorf("failed to create directory %s: %w", dir, err)
		}
	}

	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("failed to create GIF file %s: %w", path, err)
	}
	defer f.Close()

	return EncodeGIF(f, images, opts)
}

// ImageToPaletted converts an arbitrary image.Image to *image.Paletted using the standard Plan9 256-color palette.
func ImageToPaletted(img image.Image, dither bool) *image.Paletted {
	if paletted, ok := img.(*image.Paletted); ok {
		return paletted
	}

	bounds := img.Bounds()
	paletted := image.NewPaletted(bounds, palette.Plan9)

	if dither {
		draw.FloydSteinberg.Draw(paletted, bounds, img, bounds.Min)
	} else {
		draw.Src.Draw(paletted, bounds, img, bounds.Min)
	}

	return paletted
}
