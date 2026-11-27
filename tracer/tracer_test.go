package tracer

import (
	"testing"
	"time"

	"github.com/DheerendraRathor/GoTracer/models"
)

// TestGoTraceHonoursCloseChan verifies that a render started with a closable
// channel actually stops when that channel is closed, instead of tracing every
// pixel. This is what lets an agent abandon an in-flight render when its
// connection drops and return to accepting new work.
func TestGoTraceHonoursCloseChan(t *testing.T) {
	spec := models.Specification{
		Settings: models.Setting{RenderRoutines: 2, RenderDepth: 2},
		Image: models.ImageInput{
			Width: 40, Height: 20, Samples: 1,
			// Full-image patch in tracer convention: [imin, imax, jmin, jmax].
			Patch: [4]int{0, 20, 0, 40},
		},
		Scene: models.SceneInput{
			Camera: models.CameraInput{
				LookFrom:    [3]float64{0, 0, 1},
				LookAt:      [3]float64{0, 0, 0},
				UpVector:    [3]float64{0, 1, 0},
				FieldOfView: 45,
				AspectRatio: 2,
				Focus:       1,
				Aperture:    0,
			},
			AmbientLight: [3]float64{0.1, 0.1, 0.1},
		},
	}

	progress := make(chan *models.Pixel, 4096)
	stop := make(chan bool)
	done := make(chan struct{})

	// Drain concurrently until GoTrace's terminal nil sentinel: it does not
	// close the channel, so range would never return.
	go func() {
		for pixel := range progress {
			if pixel == nil {
				return
			}
		}
	}()

	go func() {
		GoTrace(&spec, true, progress, true, stop)
		close(done)
	}()

	// Cancel almost immediately.
	close(stop)

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("GoTrace did not stop after the cancellation channel was closed")
	}
}
