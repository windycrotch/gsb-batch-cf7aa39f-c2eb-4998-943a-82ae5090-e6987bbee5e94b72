package cmd

import (
	"context"
	"errors"

	"github.com/alfg/ffmpegd/ffmpeg"
)

// encodeRunner is the slice of ffmpeg behaviour a job needs. The production
// implementation drives the real binaries; tests inject a fake so the whole
// concurrency model can be exercised without ffmpeg installed.
type encodeRunner interface {
	// Probe inspects the input and returns its duration/frame metadata.
	Probe(input string) (*ffmpeg.FFProbeResponse, error)
	// NewEncode builds the (possibly two-pass) command from the payload.
	NewEncode(input, output, payload string) (*ffmpeg.Encode, error)
	// RunEncode executes the encode, honouring a prior Cancel.
	RunEncode(e *ffmpeg.Encode) error
	// Cancel stops the probe or encode at any phase.
	Cancel()
	// Progress returns the latest ffmpeg progress snapshot.
	Progress() ffmpeg.Progress
}

// ffmpegRunner runs real ffprobe/ffmpeg processes for one job. One cancellation
// backs both stages, so Cancel stops whichever process is alive and makes a
// cancel arriving during probing observable as ffmpeg.ErrCancelled.
type ffmpegRunner struct {
	ctx   context.Context
	stop  context.CancelFunc
	ff    *ffmpeg.FFmpeg
	probe ffmpeg.FFProbe
}

func newFFmpegRunner() *ffmpegRunner {
	ctx, stop := context.WithCancel(context.Background())
	return &ffmpegRunner{
		ctx:   ctx,
		stop:  stop,
		ff:    &ffmpeg.FFmpeg{},
		probe: ffmpeg.FFProbe{},
	}
}

func (r *ffmpegRunner) Probe(input string) (*ffmpeg.FFProbeResponse, error) {
	return r.probe.RunContext(r.ctx, input)
}

func (r *ffmpegRunner) NewEncode(input, output, payload string) (*ffmpeg.Encode, error) {
	return ffmpeg.NewEncode(input, output, payload)
}

func (r *ffmpegRunner) RunEncode(e *ffmpeg.Encode) error {
	err := r.ff.RunEncode(e)
	// A cancel that lands while ffmpeg is starting (no process yet) surfaces
	// through FFmpeg's own guard; killing a running process does too. Keep the
	// mapping explicit so callers only ever see ErrCancelled.
	if errors.Is(err, ffmpeg.ErrCancelled) || r.ctx.Err() != nil {
		return ffmpeg.ErrCancelled
	}
	return err
}

func (r *ffmpegRunner) Cancel() {
	r.stop()
	r.ff.Cancel()
}

func (r *ffmpegRunner) Progress() ffmpeg.Progress {
	return r.ff.Progress()
}
