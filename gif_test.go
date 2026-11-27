package canvas

import (
	"bytes"
	"image"
	"image/color"
	"image/gif"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestEncodeGIF(t *testing.T) {
	// Create 3 simple dummy frames (10x10) with different colors
	frames := make([]image.Image, 3)
	colors := []color.RGBA{
		{R: 255, G: 0, B: 0, A: 255},
		{R: 0, G: 255, B: 0, A: 255},
		{R: 0, G: 0, B: 255, A: 255},
	}

	for i := 0; i < 3; i++ {
		img := image.NewRGBA(image.Rect(0, 0, 10, 10))
		for y := 0; y < 10; y++ {
			for x := 0; x < 10; x++ {
				img.Set(x, y, colors[i])
			}
		}
		frames[i] = img
	}

	t.Run("default options", func(t *testing.T) {
		var buf bytes.Buffer
		err := EncodeGIF(&buf, frames, nil)
		if err != nil {
			t.Fatalf("EncodeGIF failed: %v", err)
		}

		decoded, err := gif.DecodeAll(&buf)
		if err != nil {
			t.Fatalf("failed to decode generated GIF: %v", err)
		}

		if len(decoded.Image) != 3 {
			t.Errorf("expected 3 frames, got %d", len(decoded.Image))
		}
		if decoded.LoopCount != 0 {
			t.Errorf("expected LoopCount 0, got %d", decoded.LoopCount)
		}
	})

	t.Run("custom options with delay and loop count", func(t *testing.T) {
		var buf bytes.Buffer
		dither := false
		opts := &GIFOptions{
			Delay:     10,
			LoopCount: 5,
			Dither:    &dither,
		}
		err := EncodeGIF(&buf, frames, opts)
		if err != nil {
			t.Fatalf("EncodeGIF failed: %v", err)
		}

		decoded, err := gif.DecodeAll(&buf)
		if err != nil {
			t.Fatalf("failed to decode generated GIF: %v", err)
		}

		if len(decoded.Image) != 3 {
			t.Errorf("expected 3 frames, got %d", len(decoded.Image))
		}
		if decoded.LoopCount != 5 {
			t.Errorf("expected LoopCount 5, got %d", decoded.LoopCount)
		}
		for i, d := range decoded.Delay {
			if d != 10 {
				t.Errorf("expected frame %d delay to be 10, got %d", i, d)
			}
		}
	})

	t.Run("empty frames error", func(t *testing.T) {
		var buf bytes.Buffer
		err := EncodeGIF(&buf, nil, nil)
		if err == nil {
			t.Error("expected error for empty frames, got nil")
		}
	})
}

func TestSaveGIF(t *testing.T) {
	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "sub", "test.gif")

	img1 := image.NewRGBA(image.Rect(0, 0, 8, 8))
	img2 := image.NewRGBA(image.Rect(0, 0, 8, 8))
	frames := []image.Image{img1, img2}

	err := SaveGIF(outPath, frames, nil)
	if err != nil {
		t.Fatalf("SaveGIF failed: %v", err)
	}

	info, err := os.Stat(outPath)
	if err != nil {
		t.Fatalf("GIF file was not created: %v", err)
	}
	if info.Size() == 0 {
		t.Errorf("GIF file is empty")
	}
}

func TestGIFRecorder(t *testing.T) {
	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "record.gif")

	rec := newGIFRecorder(60)
	var wg sync.WaitGroup
	wg.Add(1)

	var callbackPath string
	var callbackErr error

	opts := &GIFOptions{
		OnComplete: func(path string, err error) {
			callbackPath = path
			callbackErr = err
			wg.Done()
		},
	}

	rec.start(outPath, 3, opts)
	if !rec.isRecording() {
		t.Error("expected recorder to be active")
	}

	ctx := NewContext(10, 10)

	// Capture frame 1
	ctx.BackgroundRGB(1, 0, 0)
	rec.capture(ctx)
	if !rec.isRecording() {
		t.Error("expected recorder to still be active after frame 1")
	}

	// Capture frame 2
	ctx.BackgroundRGB(0, 1, 0)
	rec.capture(ctx)
	if !rec.isRecording() {
		t.Error("expected recorder to still be active after frame 2")
	}

	// Capture frame 3 (triggers complete)
	ctx.BackgroundRGB(0, 0, 1)
	rec.capture(ctx)
	if rec.isRecording() {
		t.Error("expected recorder to become inactive after reaching target frames")
	}

	// Wait for async encoding
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		if callbackErr != nil {
			t.Fatalf("recording complete callback returned error: %v", callbackErr)
		}
		if callbackPath != outPath {
			t.Errorf("expected callback path %s, got %s", outPath, callbackPath)
		}
		// Verify file exists
		if _, err := os.Stat(outPath); os.IsNotExist(err) {
			t.Errorf("expected recorded GIF file to exist: %s", outPath)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for GIF recording completion")
	}
}

func TestCanvas_RecordGIF_Integration(t *testing.T) {
	c := NewCanvas(nil)
	if c.IsRecordingGIF() {
		t.Error("expected IsRecordingGIF to be false initially")
	}

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "canvas_record.gif")

	c.RecordGIF(outPath, 10)
	if !c.IsRecordingGIF() {
		t.Error("expected IsRecordingGIF to be true after RecordGIF call")
	}
}

// solidContext returns a context filled with the given color.
func solidContext(c color.RGBA) *Context {
	ctx := NewContext(8, 8)
	ctx.SetColor(c)
	ctx.Clear()
	return ctx
}

// decodedFrameColors returns the color at pixel (0,0) of every frame.
func decodedFrameColors(t *testing.T, path string) []color.RGBA {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("failed to open recorded GIF %s: %v", path, err)
	}
	defer f.Close()

	decoded, err := gif.DecodeAll(f)
	if err != nil {
		t.Fatalf("failed to decode recorded GIF %s: %v", path, err)
	}
	colors := make([]color.RGBA, len(decoded.Image))
	for i, frame := range decoded.Image {
		colors[i] = color.RGBAModel.Convert(frame.At(0, 0)).(color.RGBA)
	}
	return colors
}

func waitForCompletion(t *testing.T, ch <-chan gifResult, what string) gifResult {
	t.Helper()
	select {
	case res := <-ch:
		return res
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		return gifResult{}
	}
}

type gifResult struct {
	path string
	err  error
}

// TestGIFRecorder_PausedRedraw tests that repeatedly redrawing an unchanged
// canvas does not inflate the frame count or introduce duplicate frames. Only
// a genuinely new displayed frame advances the recording.
func TestGIFRecorder_PausedRedraw(t *testing.T) {
	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "paused.gif")

	rec := newGIFRecorder(60)
	done := make(chan gifResult, 1)
	dither := false
	rec.start(outPath, 3, &GIFOptions{
		Dither: &dither,
		OnComplete: func(path string, err error) {
			done <- gifResult{path, err}
		},
	})

	ctx := solidContext(color.RGBA{R: 255, A: 255})

	// First displayed frame is accepted.
	rec.capture(ctx)
	// Redraw the exact same pixels as a paused canvas would. These must not
	// count as new frames.
	for i := 0; i < 10; i++ {
		rec.capture(ctx)
	}
	if !rec.isRecording() {
		t.Fatal("expected recorder to stay active while only duplicate frames were offered")
	}

	// Now two genuinely new frames arrive; the recording should complete with
	// exactly three frames: red, green, blue.
	ctx = solidContext(color.RGBA{G: 255, A: 255})
	rec.capture(ctx)
	if !rec.isRecording() {
		t.Fatal("expected recorder to still be active after the second distinct frame")
	}
	ctx = solidContext(color.RGBA{B: 255, A: 255})
	rec.capture(ctx)

	if rec.isRecording() {
		t.Fatal("expected recorder to stop collecting once the target frame count was reached")
	}

	res := waitForCompletion(t, done, "paused-redraw recording")
	if res.err != nil {
		t.Fatalf("recording failed: %v", res.err)
	}
	if res.path != outPath {
		t.Errorf("expected completion path %q, got %q", outPath, res.path)
	}

	colors := decodedFrameColors(t, outPath)
	if len(colors) != 3 {
		t.Fatalf("expected exactly 3 frames in the GIF, got %d", len(colors))
	}
	want := []color.RGBA{
		{R: 255, A: 255},
		{G: 255, A: 255},
		{B: 255, A: 255},
	}
	for i := range want {
		if colors[i] != want[i] {
			t.Errorf("frame %d: expected %v, got %v", i, want[i], colors[i])
		}
	}
}

// TestGIFRecorder_RestartBeforeComplete tests that starting a new recording
// while the previous one is still collecting discards the old partial frames,
// so the new recording starts empty and each recording completes independently.
func TestGIFRecorder_RestartBeforeComplete(t *testing.T) {
	tmpDir := t.TempDir()
	oldPath := filepath.Join(tmpDir, "old.gif")
	newPath := filepath.Join(tmpDir, "new.gif")

	rec := newGIFRecorder(60)
	dither := false
	oldDone := make(chan gifResult, 1)
	newDone := make(chan gifResult, 1)

	rec.start(oldPath, 3, &GIFOptions{
		Dither:     &dither,
		OnComplete: func(path string, err error) { oldDone <- gifResult{path, err} },
	})

	// Collect two frames of the old recording but never finish it.
	rec.capture(solidContext(color.RGBA{R: 255, A: 255}))
	rec.capture(solidContext(color.RGBA{G: 255, A: 255}))

	// Restart with a different target and different frames.
	rec.start(newPath, 2, &GIFOptions{
		Dither:     &dither,
		OnComplete: func(path string, err error) { newDone <- gifResult{path, err} },
	})
	// The old partial frames must not count: after two captures the new
	// recording is exactly full.
	rec.capture(solidContext(color.RGBA{B: 255, A: 255}))
	if !rec.isRecording() {
		t.Fatal("expected new recording to still be active after one captured frame")
	}
	rec.capture(solidContext(color.RGBA{R: 255, G: 255, A: 255}))

	res := waitForCompletion(t, newDone, "restarted recording")
	if res.err != nil {
		t.Fatalf("new recording failed: %v", res.err)
	}
	if res.path != newPath {
		t.Errorf("expected completion path %q, got %q", newPath, res.path)
	}

	colors := decodedFrameColors(t, newPath)
	if len(colors) != 2 {
		t.Fatalf("expected new recording to contain 2 frames, got %d", len(colors))
	}
	if colors[0] != (color.RGBA{B: 255, A: 255}) || colors[1] != (color.RGBA{R: 255, G: 255, A: 255}) {
		t.Errorf("new recording contains frames from the discarded session: %v", colors)
	}

	// The abandoned session should never produce a notification or a file.
	select {
	case res := <-oldDone:
		t.Fatalf("abandoned recording unexpectedly completed: path=%s err=%v", res.path, res.err)
	case <-time.After(200 * time.Millisecond):
	}
	if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
		t.Errorf("abandoned recording should not have written %s (stat err=%v)", oldPath, err)
	}
}

// TestGIFRecorder_ConcurrentNotifications tests that when recordings complete in
// overlapping background writes, every notification carries the path and
// options of the session that initiated it.
func TestGIFRecorder_ConcurrentNotifications(t *testing.T) {
	tmpDir := t.TempDir()
	rec := newGIFRecorder(60)
	dither := false

	firstDone := make(chan gifResult, 1)
	secondDone := make(chan gifResult, 1)

	firstPath := filepath.Join(tmpDir, "first.gif")
	rec.start(firstPath, 2, &GIFOptions{
		Dither:     &dither,
		OnComplete: func(path string, err error) { firstDone <- gifResult{path, err} },
	})
	rec.capture(solidContext(color.RGBA{R: 255, A: 255}))
	rec.capture(solidContext(color.RGBA{G: 255, A: 255}))

	// Start the second recording immediately, while the first is still being
	// written in the background.
	secondPath := filepath.Join(tmpDir, "second.gif")
	rec.start(secondPath, 2, &GIFOptions{
		Dither:     &dither,
		OnComplete: func(path string, err error) { secondDone <- gifResult{path, err} },
	})
	rec.capture(solidContext(color.RGBA{B: 255, A: 255}))
	rec.capture(solidContext(color.RGBA{R: 255, G: 255, A: 255}))

	first := waitForCompletion(t, firstDone, "first recording")
	second := waitForCompletion(t, secondDone, "second recording")

	if first.err != nil || second.err != nil {
		t.Fatalf("unexpected errors: first=%v second=%v", first.err, second.err)
	}
	if first.path != firstPath {
		t.Errorf("first notification reported path %q, want %q", first.path, firstPath)
	}
	if second.path != secondPath {
		t.Errorf("second notification reported path %q, want %q", second.path, secondPath)
	}

	firstColors := decodedFrameColors(t, firstPath)
	secondColors := decodedFrameColors(t, secondPath)
	if len(firstColors) != 2 || firstColors[0] != (color.RGBA{R: 255, A: 255}) {
		t.Errorf("first recording has unexpected content: %v", firstColors)
	}
	if len(secondColors) != 2 || secondColors[0] != (color.RGBA{B: 255, A: 255}) {
		t.Errorf("second recording has unexpected content: %v", secondColors)
	}
}

// TestGIFRecorder_WriteFailureRecovery tests that a failing background write is
// reported through that session's notification and that a later recording still
// collects frames and produces a decodable GIF.
func TestGIFRecorder_WriteFailureRecovery(t *testing.T) {
	tmpDir := t.TempDir()

	rec := newGIFRecorder(60)
	dither := false

	// Point the first recording at an existing directory, which cannot be
	// opened as a GIF file, forcing os.Create to fail.
	failDone := make(chan gifResult, 1)
	rec.start(tmpDir, 2, &GIFOptions{
		Dither:     &dither,
		OnComplete: func(path string, err error) { failDone <- gifResult{path, err} },
	})
	rec.capture(solidContext(color.RGBA{R: 255, A: 255}))
	rec.capture(solidContext(color.RGBA{G: 255, A: 255}))

	if rec.isRecording() {
		t.Fatal("expected recorder to stop collecting after reaching the target, even though writing will fail")
	}

	failed := waitForCompletion(t, failDone, "failing recording")
	if failed.err == nil {
		t.Fatal("expected a write error to be reported through the completion notification")
	}
	if failed.path != tmpDir {
		t.Errorf("failure notification reported path %q, want %q", failed.path, tmpDir)
	}

	// A subsequent recording must work normally.
	recoverPath := filepath.Join(tmpDir, "recovered.gif")
	recoverDone := make(chan gifResult, 1)
	rec.start(recoverPath, 3, &GIFOptions{
		Dither:     &dither,
		OnComplete: func(path string, err error) { recoverDone <- gifResult{path, err} },
	})
	ctx := solidContext(color.RGBA{R: 255, A: 255})
	rec.capture(ctx)
	rec.capture(solidContext(color.RGBA{G: 255, A: 255}))
	rec.capture(solidContext(color.RGBA{B: 255, A: 255}))

	recovered := waitForCompletion(t, recoverDone, "recovery recording")
	if recovered.err != nil {
		t.Fatalf("recording after failure returned error: %v", recovered.err)
	}
	colors := decodedFrameColors(t, recoverPath)
	if len(colors) != 3 {
		t.Fatalf("expected 3 frames after recovery, got %d", len(colors))
	}
}

// TestCanvas_RecordGIF_PausedRedraw verifies the same behavior through the
// Canvas API: a paused canvas with no new content cannot complete a recording
// through repeated single redraws, and status reporting is accurate.
func TestCanvas_RecordGIF_PausedRedraw(t *testing.T) {
	c := NewCanvas(&CanvasConfig{Width: 8, Height: 8})
	c.NoLoop()

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "canvas_paused.gif")
	done := make(chan gifResult, 1)
	dither := false

	c.RecordGIF(outPath, 2, &GIFOptions{
		Dither:     &dither,
		OnComplete: func(path string, err error) { done <- gifResult{path, err} },
	})

	c.context.SetColor(color.RGBA{R: 255, A: 255})
	c.context.Clear()
	// Simulate several paused single-frame redraws of identical content.
	for i := 0; i < 5; i++ {
		c.Redraw()
		c.recorder.capture(c.context)
	}
	if !c.IsRecordingGIF() {
		t.Fatal("expected repeated redraws of unchanged content not to fill the recording")
	}

	// A genuinely new frame advances progress.
	c.context.SetColor(color.RGBA{G: 255, A: 255})
	c.context.Clear()
	c.recorder.capture(c.context)

	// Once full, the recording must no longer report as collecting even while
	// the background write has not necessarily finished.
	if c.IsRecordingGIF() {
		t.Fatal("expected IsRecordingGIF to be false once the target frame count was reached")
	}

	res := waitForCompletion(t, done, "canvas paused-redraw recording")
	if res.err != nil {
		t.Fatalf("canvas recording failed: %v", res.err)
	}
	colors := decodedFrameColors(t, outPath)
	if len(colors) != 2 {
		t.Fatalf("expected 2 frames, got %d", len(colors))
	}
}

func TestContext_CloneImage(t *testing.T) {
	ctx := NewContext(10, 10)
	ctx.BackgroundRGB(1, 0, 0)

	cloned := ctx.CloneImage()
	if cloned == nil {
		t.Fatal("expected cloned image to not be nil")
	}

	// Verify cloned pixels match
	if cloned.Pix[0] != 255 || cloned.Pix[1] != 0 || cloned.Pix[2] != 0 {
		t.Errorf("cloned image pixel mismatch")
	}

	// Modify original context, cloned should remain unchanged
	ctx.BackgroundRGB(0, 0, 1)
	if cloned.Pix[0] != 255 || cloned.Pix[2] != 0 {
		t.Errorf("cloned image was mutated when context changed")
	}
}
