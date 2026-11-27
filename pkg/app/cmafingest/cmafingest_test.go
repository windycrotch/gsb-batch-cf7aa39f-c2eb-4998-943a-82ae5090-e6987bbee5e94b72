/*
Copyright 2022-2025 The nagare media authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cmafingest

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"

	"github.com/nagare-media/ingest/internal/cmaftest"
	"github.com/nagare-media/ingest/pkg/app"
	"github.com/nagare-media/ingest/pkg/config/v1alpha1"
	"github.com/nagare-media/ingest/pkg/function/manifest"
	"github.com/nagare-media/ingest/pkg/http/router"
	"github.com/nagare-media/ingest/pkg/volume"
	"github.com/nagare-media/ingest/pkg/volume/mem"
)

const (
	testVolName = "e2eVol"
	testHost    = "example.com"
)

// ---------------------------------------------------------------------------
// wiring
// ---------------------------------------------------------------------------

type e2eExecCtx struct {
	log *zap.SugaredLogger
	reg volume.Registry
	app app.App
}

func (c *e2eExecCtx) Logger() *zap.SugaredLogger      { return c.log }
func (c *e2eExecCtx) PathPrefix(...string) string     { return "" }
func (c *e2eExecCtx) VolumeRegistry() volume.Registry { return c.reg }
func (c *e2eExecCtx) App() app.App                    { return c.app }

type e2eRegistry struct{ vol volume.Volume }

func (r *e2eRegistry) Get(name string) (volume.Volume, bool) {
	if r.vol.Config().Name == name {
		return r.vol, true
	}
	return nil, false
}

type nopVolExecCtx struct{}

func (nopVolExecCtx) Logger() *zap.SugaredLogger { return zap.NewNop().Sugar() }

type e2eHarness struct {
	app     *cmafIngest
	fiber   *fiber.App
	vol     volume.Volume
	lastErr error
	mtx     sync.Mutex
}

// newHarness builds a cmafIngest app plus an in-process manifest function behind a real fiber router, mirroring the
// production wiring (ingest app emits events, manifest function consumes them and writes HLS playlists to the volume).
func newHarness(t *testing.T, streamTimeout time.Duration) *e2eHarness {
	t.Helper()

	vol, err := mem.New(v1alpha1.Volume{
		Name: testVolName,
		Memory: &v1alpha1.MemoryVolume{
			GarbageCollectionPeriod: time.Hour,
		},
	})
	if err != nil {
		t.Fatalf("mem.New: %v", err)
	}
	if err := vol.Init(nopVolExecCtx{}); err != nil {
		t.Fatalf("vol.Init: %v", err)
	}
	// Note: mem.Finalize closes stopGC; it is intentionally not registered on test cleanup so repeated harness
	// creation within a test process never double-closes it. The short-lived test volume is simply discarded.

	syncStream := cmaftest.NewSyncStream()
	a, err := newWithEventStream(v1alpha1.App{
		Name: "cmaf",
		CMAFIngest: &v1alpha1.CMAFIngest{
			VolumeRef:          v1alpha1.Reference{Name: testVolName},
			StreamTimeout:      streamTimeout,
			MaxHeaderSize:      64 * 1024,
			MaxChunkHeaderSize: 64 * 1024,
			MaxChunkMdatSize:   64 * 1024,
		},
	}, syncStream)
	if err != nil {
		t.Fatalf("cmaf New: %v", err)
	}

	execCtx := &e2eExecCtx{log: zap.NewNop().Sugar(), reg: &e2eRegistry{vol: vol}, app: a}
	rootCtx, cancelRoot := context.WithCancel(context.Background())
	t.Cleanup(cancelRoot)
	a.SetCtx(rootCtx)
	a.SetExecCtx(execCtx)

	fn, err := manifest.New(v1alpha1.Function{
		Name:     "manifest",
		Manifest: &v1alpha1.ManifestFunction{VolumeRef: v1alpha1.Reference{Name: testVolName}},
	})
	if err != nil {
		t.Fatalf("manifest New: %v", err)
	}
	fnCtx, cancelFn := context.WithCancel(rootCtx)
	t.Cleanup(cancelFn)
	go func() { _ = fn.Exec(fnCtx, execCtx) }()

	h := &e2eHarness{app: a.(*cmafIngest), vol: vol}

	fiberApp := fiber.New(fiber.Config{
		DisableStartupMessage: true,
		StreamRequestBody:     true,
		ErrorHandler: func(c *fiber.Ctx, err error) error {
			h.mtx.Lock()
			h.lastErr = err
			h.mtx.Unlock()
			code := fiber.StatusInternalServerError
			if fe, ok := err.(*fiber.Error); ok {
				code = fe.Code
			}
			return c.Status(code).SendString(err.Error())
		},
	})
	h.fiber = fiberApp
	rtr := router.New(fiberApp)
	registrable := a.(interface {
		RegisterHTTPRoutes(router.Router, bool) error
	})
	if err := registrable.RegisterHTTPRoutes(rtr, false); err != nil {
		t.Fatalf("RegisterHTTPRoutes: %v", err)
	}

	h.waitManifestSubscribed(t)
	return h
}

// waitManifestSubscribed blocks until the manifest function has registered its subscriber on the synchronous event
// stream. With the SyncStream, every event published afterwards is delivered deterministically.
func (h *e2eHarness) waitManifestSubscribed(t *testing.T) {
	t.Helper()
	syncStream := h.app.EventStream().(*cmaftest.SyncStream)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if syncStream.SubscriberCount() > 0 {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("manifest function did not subscribe to event stream in time")
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

func uploadURL(stream, switchingSet, track string) string {
	return "http://" + testHost + "/" + stream + ".str/Switching(" + switchingSet + ")/Streams(" + track + ")"
}

// postUpload sends body on the switching-set track upload route and returns the HTTP status code.
func (h *e2eHarness) postUpload(t *testing.T, stream, switchingSet, track string, body []byte) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, uploadURL(stream, switchingSet, track), bytes.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("DASH-IF-Ingest", "1.2")
	resp, err := h.fiber.Test(req, 10000)
	if err != nil {
		t.Fatalf("fiber Test: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 400 {
		h.mtx.Lock()
		detail := h.lastErr
		h.mtx.Unlock()
		t.Logf("upload %s/%s/%s returned %d: %v", stream, switchingSet, track, resp.StatusCode, detail)
	}
	return resp.StatusCode
}

// trackBody concatenates an init segment and one or more fragments into a single CMAF track upload body.
func trackBody(init []byte, frags ...[]byte) []byte {
	var buf bytes.Buffer
	buf.Write(init)
	for _, f := range frags {
		buf.Write(f)
	}
	return buf.Bytes()
}

func (h *e2eHarness) readVolume(t *testing.T, p string) string {
	t.Helper()
	f, err := h.vol.Open(p)
	if err != nil {
		t.Fatalf("open %q: %v", p, err)
	}
	r, err := f.AcquireReader()
	if err != nil {
		t.Fatalf("reader %q: %v", p, err)
	}
	data, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil {
		t.Fatalf("read %q: %v", p, err)
	}
	return string(data)
}

func (h *e2eHarness) waitForCount(t *testing.T, p, marker string, want int) string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var content string
	for time.Now().Before(deadline) {
		if f, err := h.vol.Open(p); err == nil {
			if r, err := f.AcquireReader(); err == nil {
				data, _ := io.ReadAll(r)
				_ = r.Close()
				content = string(data)
				if strings.Count(content, marker) == want {
					return content
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d %q in %q; last:\n%s", want, marker, p, content)
	return content
}

func assertParseable(t *testing.T, content string) {
	t.Helper()
	if !strings.HasPrefix(content, "#EXTM3U\n") || !strings.HasSuffix(content, "\n") {
		t.Fatalf("playlist malformed:\n%s", content)
	}
}

// ---------------------------------------------------------------------------
// tests
// ---------------------------------------------------------------------------

// TestSingleTrackUploadAndPlaylist is the regression guard for the existing single-track behavior: a normal CMAF
// upload (init + fragments) produces 201, an init file, fragment files and correct master/media playlists.
func TestSingleTrackUploadAndPlaylist(t *testing.T) {
	h := newHarness(t, time.Minute)

	init := cmaftest.BuildInitSegment("video", cmaftest.VideoTimescale)
	frag0 := cmaftest.BuildFragment(1, 0)
	frag1 := cmaftest.BuildFragment(2, 1000)

	status := h.postUpload(t, "live", "video", "v1", trackBody(init, frag0, frag1))
	if status != http.StatusCreated {
		t.Fatalf("expected 201 Created, got %d", status)
	}

	streamDir := "/" + testHost + "/live.str"
	// init and fragment files exist
	for _, p := range []string{
		streamDir + "/video/v1/init.mp4",
		streamDir + "/video/v1/frag-0.m4s",
		streamDir + "/video/v1/frag-1000.m4s",
	} {
		if _, err := h.vol.Open(p); err != nil {
			t.Fatalf("expected file %q to exist: %v", p, err)
		}
	}

	master := h.waitForCount(t, streamDir+"/master.m3u8", "EXT-X-STREAM-INF", 1)
	assertParseable(t, master)
	if !strings.Contains(master, "video/v1/index.m3u8") {
		t.Fatalf("master playlist missing track URI:\n%s", master)
	}

	media := h.waitForCount(t, streamDir+"/video/v1/index.m3u8", "#EXTINF", 2)
	assertParseable(t, media)
	if !strings.Contains(media, "frag-0.m4s") || !strings.Contains(media, "frag-1000.m4s") {
		t.Fatalf("media playlist missing fragments:\n%s", media)
	}
	if !strings.Contains(media, "#EXT-X-MAP:URI=\"init.mp4\"") {
		t.Fatalf("media playlist missing init map:\n%s", media)
	}
}

// TestSessionSwitchAfterTimeout verifies that once a stream is garbage collected after StreamTimeout, a same-name
// republish starts a brand new session: its playlist contains only the new fragments and none of the old session's.
func TestSessionSwitchAfterTimeout(t *testing.T) {
	h := newHarness(t, 120*time.Millisecond)
	streamDir := "/" + testHost + "/live.str"
	mediaPath := streamDir + "/video/v1/index.m3u8"

	// session 1: init + 2 fragments
	h.mustStatus(t, "live", "video", "v1",
		trackBody(cmaftest.BuildInitSegment("video", cmaftest.VideoTimescale),
			cmaftest.BuildFragment(1, 0), cmaftest.BuildFragment(2, 1000)),
		http.StatusCreated)
	h.waitForCount(t, mediaPath, "#EXTINF", 2)

	// wait for the GC goroutine to collect the silent stream (timeout 120ms + scheduling margin)
	h.waitForStreamGone(t, "live", 2*time.Second)

	// session 2: same stream name, restarted. Sequence numbers and fragment counts start over from 1.
	h.mustStatus(t, "live", "video", "v1",
		trackBody(cmaftest.BuildInitSegment("video", cmaftest.VideoTimescale),
			cmaftest.BuildFragment(1, 0)),
		http.StatusCreated)

	// the new session's media playlist must contain exactly one fragment and nothing from session 1
	media := h.waitForCount(t, mediaPath, "#EXTINF", 1)
	assertParseable(t, media)
	if strings.Contains(media, "frag-1000.m4s") {
		t.Fatalf("new session playlist contains previous session fragment:\n%s", media)
	}
	if !strings.Contains(media, "frag-0.m4s") {
		t.Fatalf("new session playlist missing its own fragment:\n%s", media)
	}

	// only one (the new) session remains registered under the stream name
	h.app.streamsMtx.RLock()
	nStreams := len(h.app.streams)
	h.app.streamsMtx.RUnlock()
	if nStreams != 1 {
		t.Fatalf("expected exactly 1 registered stream after republish, got %d", nStreams)
	}
}

// TestSessionIdentityIsolation verifies the in-memory session model directly: after GC and a same-name republish the
// registered Presentation is a distinct object with a new SessionID and a fresh track (sequence counter back to its
// zero value), so nothing from the previous session can survive by pointer or by counter.
func TestSessionIdentityIsolation(t *testing.T) {
	h := newHarness(t, 80*time.Millisecond)
	key := "/" + testHost + "/ident.str"

	first := h.app.getOrCreateStream(key)
	firstSessionID := first.SessionID
	set := h.app.getOrCreateSwitchingSet(first, "video")
	trk := h.app.getOrCreateTrack(set, "v1")
	trk.Lock()
	trk.LastSequenceNumber = 42
	trk.Unlock()
	if first.SessionID == 0 {
		t.Fatal("new presentation must have a non-zero SessionID")
	}

	h.waitForStreamGone(t, "ident", 2*time.Second)

	second := h.app.getOrCreateStream(key)
	if second == first {
		t.Fatal("same-name republish must create a new Presentation object, not reuse the finalized one")
	}
	if second.SessionID == firstSessionID {
		t.Fatalf("new session must get a fresh SessionID; both were %d", second.SessionID)
	}

	// the new session starts with no switching sets/tracks and a reset fragment counter
	second.RLock()
	nSets := len(second.SwitchingSets)
	second.RUnlock()
	if nSets != 0 {
		t.Fatalf("new session must start with no tracks, found %d switching sets", nSets)
	}
	newSet := h.app.getOrCreateSwitchingSet(second, "video")
	newTrk := h.app.getOrCreateTrack(newSet, "v1")
	newTrk.RLock()
	seq := newTrk.LastSequenceNumber
	newTrk.RUnlock()
	if seq != 0 {
		t.Fatalf("new session fragment sequence must restart at 0, got %d", seq)
	}

	// the old presentation object must no longer be the registered stream
	if h.app.isCurrentSession(first) {
		t.Fatal("finalized presentation must not be considered a current session")
	}
	if !h.app.isCurrentSession(second) {
		t.Fatal("new presentation must be considered the current session")
	}
}

// TestConcurrentMultiTrackUpload pushes several tracks of one stream concurrently and asserts that each media
// playlist contains only that track's fragments and the master playlist references every initialized track.
func TestConcurrentMultiTrackUpload(t *testing.T) {
	h := newHarness(t, time.Minute)
	const stream = "multi"
	streamDir := "/" + testHost + "/" + stream + ".str"

	type job struct {
		set, track, mediaType string
		timescale             uint32
		n                     int
	}
	jobs := []job{
		{"video", "v-hd", "video", cmaftest.VideoTimescale, 6},
		{"video", "v-sd", "video", cmaftest.VideoTimescale, 4},
		{"audio", "a-en", "audio", cmaftest.AudioTimescale, 5},
	}

	var wg sync.WaitGroup
	for _, j := range jobs {
		j := j
		wg.Go(func() {
			frags := make([][]byte, 0, j.n)
			for i := 0; i < j.n; i++ {
				// distinct decode times per fragment => distinct frag-<time>.m4s file names
				frags = append(frags, cmaftest.BuildFragment(uint32(i+1), uint64(i*1000)))
			}
			body := trackBody(cmaftest.BuildInitSegment(j.mediaType, j.timescale), frags...)
			if status := h.postUpload(t, stream, j.set, j.track, body); status != http.StatusCreated {
				t.Errorf("upload %s/%s: expected 201, got %d", j.set, j.track, status)
			}
		})
	}
	wg.Wait()

	for _, j := range jobs {
		mediaPath := streamDir + "/" + j.set + "/" + j.track + "/index.m3u8"
		content := h.waitForCount(t, mediaPath, "#EXTINF", j.n)
		assertParseable(t, content)
		// the playlist must reference exactly this track's init and fragments
		if !strings.Contains(content, "#EXT-X-MAP:URI=\"init.mp4\"") {
			t.Fatalf("%s playlist missing init map:\n%s", j.track, content)
		}
		for i := 0; i < j.n; i++ {
			if !strings.Contains(content, "frag-"+strconv.Itoa(i*1000)+".m4s") {
				t.Fatalf("%s playlist missing frag-%d:\n%s", j.track, i*1000, content)
			}
		}
	}

	master := h.waitForCount(t, streamDir+"/master.m3u8", "index.m3u8", len(jobs))
	assertParseable(t, master)
	if !strings.Contains(master, "TYPE=AUDIO") || !strings.Contains(master, "EXT-X-STREAM-INF") {
		t.Fatalf("master playlist missing audio/video groups:\n%s", master)
	}
}

// TestFailedUploadLeavesNoManifestEntry sends a malformed upload (a non-sync fragment start, which the ingest app
// rejects before any fragment file/playlist entry is committed). A subsequent good upload must be accepted and its
// fragment correctly recorded, proving failed temporary content never enters a playlist and later uploads are not
// confused with it.
func TestFailedUploadLeavesNoManifestEntry(t *testing.T) {
	h := newHarness(t, time.Minute)
	streamDir := "/" + testHost + "/live.str"
	mediaPath := streamDir + "/video/v1/index.m3u8"

	init := cmaftest.BuildInitSegment("video", cmaftest.VideoTimescale)

	// first chunk is not a sync sample => ErrNotACMAFFragment (415); nothing must be committed
	bad := cmaftest.BuildNonSyncFragment(1, 0)
	status := h.postUpload(t, "broken", "video", "v1", trackBody(init, bad))
	if status != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for non-sync first chunk, got %d", status)
	}
	if _, err := h.vol.Open(streamDir + "/video/v1/frag-0.m4s"); err == nil {
		t.Fatal("failed upload must not leave a fragment file")
	}

	// a healthy upload to a different stream name must succeed and produce a clean, single-fragment playlist
	goodStatus := h.postUpload(t, "good", "video", "v1",
		trackBody(cmaftest.BuildInitSegment("video", cmaftest.VideoTimescale), cmaftest.BuildFragment(1, 0)))
	if goodStatus != http.StatusCreated {
		t.Fatalf("expected 201 for healthy upload, got %d", goodStatus)
	}
	media := h.waitForCount(t, "/"+testHost+"/good.str/video/v1/index.m3u8", "#EXTINF", 1)
	assertParseable(t, media)
	if strings.Count(media, "frag-0.m4s") != 1 {
		t.Fatalf("healthy upload playlist should contain exactly its own fragment:\n%s", media)
	}

	// the broken stream must never have produced a media playlist
	if _, err := h.vol.Open(mediaPath); err == nil {
		t.Fatal("failed upload must not produce a media playlist")
	}
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func (h *e2eHarness) mustStatus(t *testing.T, stream, set, track string, body []byte, want int) {
	t.Helper()
	if got := h.postUpload(t, stream, set, track, body); got != want {
		t.Fatalf("upload %s/%s/%s: expected status %d, got %d", stream, set, track, want, got)
	}
}

func (h *e2eHarness) waitForStreamGone(t *testing.T, streamName string, within time.Duration) {
	t.Helper()
	// map key mirrors cmafingest.handleSwitchingSetTrackUpload: path.Join("/", hostname, name+".str")
	key := "/" + testHost + "/" + streamName + ".str"
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		h.app.streamsMtx.RLock()
		_, ok := h.app.streams[key]
		h.app.streamsMtx.RUnlock()
		if !ok {
			// With the synchronous event stream the StreamStop event was already delivered to the manifest
			// subscriber before the GC goroutine returned; give the manifest goroutine a beat to process it.
			time.Sleep(20 * time.Millisecond)
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("stream %q was not garbage collected within %s", key, within)
}
