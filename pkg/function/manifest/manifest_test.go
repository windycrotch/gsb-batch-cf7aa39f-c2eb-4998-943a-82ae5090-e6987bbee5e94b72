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

package manifest

import (
	"context"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/nagare-media/ingest/internal/cmaftest"
	"github.com/nagare-media/ingest/pkg/app"
	"github.com/nagare-media/ingest/pkg/config/v1alpha1"
	"github.com/nagare-media/ingest/pkg/event"
	"github.com/nagare-media/ingest/pkg/media"
	"github.com/nagare-media/ingest/pkg/volume"
	"github.com/nagare-media/ingest/pkg/volume/mem"
)

const (
	testPathPrefix = "/test"
	volName        = "testVol"
	streamName     = "/example.com/live.str"
)

// ---------------------------------------------------------------------------
// test doubles
// ---------------------------------------------------------------------------

type testApp struct {
	stream event.Stream
}

func newTestApp(t *testing.T) *testApp {
	t.Helper()
	return &testApp{stream: newSyncStream(t)}
}

func (a *testApp) EventStream() event.Stream { return a.stream }

type testExecCtx struct {
	app app.App
	vol volume.Volume
	log *zap.SugaredLogger
}

func (c *testExecCtx) Logger() *zap.SugaredLogger      { return c.log }
func (c *testExecCtx) PathPrefix(...string) string     { return testPathPrefix }
func (c *testExecCtx) VolumeRegistry() volume.Registry { return &testRegistry{vol: c.vol} }
func (c *testExecCtx) App() app.App                    { return c.app }

type testRegistry struct {
	vol volume.Volume
}

func (r *testRegistry) Get(name string) (volume.Volume, bool) {
	if r.vol != nil && r.vol.Config().Name == name {
		return r.vol, true
	}
	return nil, false
}

type nopVolExecCtx struct{}

func (nopVolExecCtx) Logger() *zap.SugaredLogger { return zap.NewNop().Sugar() }

func newTestVolume(t *testing.T) volume.Volume {
	t.Helper()
	vol, err := mem.New(v1alpha1.Volume{
		Name: volName,
		Memory: &v1alpha1.MemoryVolume{
			// effectively disable background GC for the short-lived test volume
			GarbageCollectionPeriod: time.Hour,
		},
	})
	if err != nil {
		t.Fatalf("mem.New: %v", err)
	}
	if err := vol.Init(nopVolExecCtx{}); err != nil {
		t.Fatalf("vol.Init: %v", err)
	}
	t.Cleanup(func() { _ = vol.Finalize(nopVolExecCtx{}) })
	return vol
}

// runManifest starts a manifest function and returns the test app (to publish events) and the concrete manifest
// (for state inspection).
func runManifest(t *testing.T, vol volume.Volume) (*testApp, *manifest) {
	t.Helper()
	fn, err := New(v1alpha1.Function{
		Name:     "manifest",
		Manifest: &v1alpha1.ManifestFunction{VolumeRef: v1alpha1.Reference{Name: volName}},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	a := newTestApp(t)
	ctx, cancel := context.WithCancel(context.Background())
	execCtx := &testExecCtx{app: &appAdapter{testApp: a}, vol: vol, log: zap.NewNop().Sugar()}

	done := make(chan struct{})
	go func() {
		_ = fn.Exec(ctx, execCtx)
		close(done)
	}()

	// Barrier: wait until the function has subscribed so events published afterwards are delivered synchronously.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if a.stream.(*syncStream).subscriberCount() > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if a.stream.(*syncStream).subscriberCount() == 0 {
		t.Fatal("manifest function did not subscribe in time")
	}
	t.Cleanup(func() {
		cancel()
		<-done
	})

	return a, fn.(*manifest)
}

// syncStream is an event.Stream that delivers events to subscribers synchronously inside Pub. This makes the test
// deterministic and immune to the production channelStream's asynchronous dispatch scheduling, while still exercising
// the exact same Pub/Sub contract.
type syncStream struct {
	mu     sync.RWMutex
	subs   []chan event.Event
	closed bool
}

func newSyncStream(t *testing.T) *syncStream {
	t.Helper()
	return &syncStream{}
}

func (s *syncStream) Start(context.Context) {}

func (s *syncStream) Pub(e event.Event) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, ch := range s.subs {
		ch <- e
	}
}

func (s *syncStream) Sub() <-chan event.Event { return s.SubBuf(event.DefaultBufferLen) }

func (s *syncStream) SubBuf(n int) <-chan event.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch := make(chan event.Event, n)
	s.subs = append(s.subs, ch)
	return ch
}

func (s *syncStream) Desub(ch <-chan event.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, sub := range s.subs {
		if sub == ch {
			s.subs = append(s.subs[:i], s.subs[i+1:]...)
			close(sub)
			return
		}
	}
}

func (s *syncStream) subscriberCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.subs)
}

// appAdapter wraps the minimal test app so it satisfies the full app.App interface.
type appAdapter struct {
	*testApp
}

func (*appAdapter) Config() v1alpha1.App   { return v1alpha1.App{} }
func (*appAdapter) SetCtx(context.Context) {}
func (*appAdapter) SetExecCtx(app.ExecCtx) {}

// ---------------------------------------------------------------------------
// event / path helpers
// ---------------------------------------------------------------------------

type pathFile struct{ name string }

func (f *pathFile) Name() string                                  { return f.name }
func (f *pathFile) AcquireReader() (volume.FileReader, error)     { return nil, os.ErrNotExist }
func (f *pathFile) AcquireWriter(bool) (volume.FileWriter, error) { return nil, os.ErrPermission }

func trackDir(p *media.Presentation, trk *media.Track) string {
	return testPathPrefix + p.Name + "/" + trk.SwitchingSet.Name + "/" + trk.Name
}

func initEvent(p *media.Presentation, trk *media.Track) *event.InitSegmentEvent {
	file := &pathFile{name: trackDir(p, trk) + "/init.mp4"}
	return event.NewInitSegmentEvent(event.InitSegmentCommittedEvent, file, trk).(*event.InitSegmentEvent)
}

func fragmentEvent(p *media.Presentation, trk *media.Track, fileName string) *event.FragmentEvent {
	file := &pathFile{name: trackDir(p, trk) + "/" + fileName}
	frag := cmaftest.FragmentWithDuration(cmaftest.SampleDuration)
	return event.NewFragmentEvent(event.FragmentCommittedEvent, file, trk, frag).(*event.FragmentEvent)
}

func mediaPlaylistPath(p *media.Presentation, trk *media.Track) string {
	return trackDir(p, trk) + "/index.m3u8"
}

func masterPlaylistPath() string {
	return testPathPrefix + streamName + "/master.m3u8"
}

// ---------------------------------------------------------------------------
// assertions
// ---------------------------------------------------------------------------

func readFile(t *testing.T, vol volume.Volume, p string) string {
	t.Helper()
	f, err := vol.Open(p)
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

func waitForFile(t *testing.T, vol volume.Volume, p string) string {
	t.Helper()
	return waitForCount(t, vol, p, "", -1)
}

// waitForCount polls until the playlist at path contains exactly want occurrences of marker. A negative want just
// waits for the file to exist.
func waitForCount(t *testing.T, vol volume.Volume, path, marker string, want int) string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var content string
	for time.Now().Before(deadline) {
		if f, err := vol.Open(path); err == nil {
			if r, err := f.AcquireReader(); err == nil {
				data, _ := io.ReadAll(r)
				_ = r.Close()
				content = string(data)
				if want < 0 || strings.Count(content, marker) == want {
					return content
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d %q in %q; last content:\n%s", want, marker, path, content)
	return content
}

func assertPlaylistParseable(t *testing.T, content string) {
	t.Helper()
	if !strings.HasPrefix(content, "#EXTM3U\n") {
		t.Fatalf("playlist does not start with #EXTM3U header:\n%s", content)
	}
	if !strings.HasSuffix(content, "\n") {
		t.Fatalf("playlist does not end with newline (possibly half-written):\n%s", content)
	}
	lines := strings.Split(content, "\n")
	for i := 0; i < len(lines); i++ {
		if strings.HasPrefix(lines[i], "#EXTINF:") {
			if i+1 >= len(lines) || lines[i+1] == "" || strings.HasPrefix(lines[i+1], "#") {
				t.Fatalf("EXTINF without a following segment URI:\n%s", content)
			}
		}
	}
}

// ---------------------------------------------------------------------------
// tests
// ---------------------------------------------------------------------------

// TestSessionSwitch_EmptyManifests verifies that after a stream is garbage collected and republished under the same
// name, the new session starts from empty playlists and none of the previous session's tracks or fragments leak in.
func TestSessionSwitch_EmptyManifests(t *testing.T) {
	vol := newTestVolume(t)
	a, fn := runManifest(t, vol)

	// session 1
	p1 := cmaftest.NewPresentation(streamName, 100)
	trk1 := cmaftest.BuildTrack(p1, "video", "v1", "vide")
	a.EventStream().Pub(initEvent(p1, trk1))
	a.EventStream().Pub(fragmentEvent(p1, trk1, "frag-0.m4s"))
	a.EventStream().Pub(fragmentEvent(p1, trk1, "frag-1000.m4s"))

	master1 := waitForFile(t, vol, masterPlaylistPath())
	assertPlaylistParseable(t, master1)
	media1 := waitForCount(t, vol, mediaPlaylistPath(p1, trk1), "#EXTINF", 2)
	assertPlaylistParseable(t, media1)

	// stream timeout => session finalized
	a.EventStream().Pub(event.NewStreamEvent(event.StreamStopEvent, p1))

	// session 2: same stream name, fresh presentation/session
	p2 := cmaftest.NewPresentation(streamName, 200)
	trk2 := cmaftest.BuildTrack(p2, "video", "v1", "vide")
	a.EventStream().Pub(initEvent(p2, trk2))
	a.EventStream().Pub(fragmentEvent(p2, trk2, "frag-0.m4s"))

	// media playlist rebuilt from scratch: exactly one segment, no old fragments
	media2 := waitForCount(t, vol, mediaPlaylistPath(p2, trk2), "#EXTINF", 1)
	assertPlaylistParseable(t, media2)
	if strings.Contains(media2, "frag-1000.m4s") {
		t.Fatalf("new session playlist contains previous session fragment:\n%s", media2)
	}
	if !strings.Contains(media2, "frag-0.m4s") {
		t.Fatalf("new session playlist missing its own fragment:\n%s", media2)
	}

	// in-memory state only holds the new session
	fn.mtx.RLock()
	sessions := fn.hls[streamName]
	nSessions := len(sessions)
	_, hasOld := sessions[p1.SessionID]
	_, hasNew := sessions[p2.SessionID]
	fn.mtx.RUnlock()
	if nSessions != 1 || hasOld || !hasNew {
		t.Fatalf("expected only new session in state; got sessions=%d old=%v new=%v", nSessions, hasOld, hasNew)
	}
}

// TestSessionSwitch_StaleEventsIgnored verifies that fragment events of an already finalized session are dropped and
// never written into a newer same-name session's playlist.
func TestSessionSwitch_StaleEventsIgnored(t *testing.T) {
	vol := newTestVolume(t)
	a, _ := runManifest(t, vol)

	p1 := cmaftest.NewPresentation(streamName, 100)
	trk1 := cmaftest.BuildTrack(p1, "video", "v1", "vide")
	a.EventStream().Pub(initEvent(p1, trk1))
	a.EventStream().Pub(fragmentEvent(p1, trk1, "frag-0.m4s"))
	_ = waitForFile(t, vol, masterPlaylistPath())

	// finalize session 1, start session 2 under the same name
	a.EventStream().Pub(event.NewStreamEvent(event.StreamStopEvent, p1))
	p2 := cmaftest.NewPresentation(streamName, 200)
	trk2 := cmaftest.BuildTrack(p2, "video", "v1", "vide")
	a.EventStream().Pub(initEvent(p2, trk2))
	a.EventStream().Pub(fragmentEvent(p2, trk2, "frag-0.m4s"))
	_ = waitForCount(t, vol, mediaPlaylistPath(p2, trk2), "#EXTINF", 1)

	// a late event from the dead session 1 must not land anywhere
	a.EventStream().Pub(fragmentEvent(p1, trk1, "frag-stale.m4s"))
	time.Sleep(60 * time.Millisecond)

	media := readFile(t, vol, mediaPlaylistPath(p2, trk2))
	if strings.Contains(media, "frag-stale.m4s") {
		t.Fatalf("stale fragment from finalized session written into new session playlist:\n%s", media)
	}
	if strings.Count(media, "#EXTINF") != 1 {
		t.Fatalf("new session playlist must keep exactly 1 segment, got:\n%s", media)
	}
}

// TestConcurrentMultiTrackIsolation uploads several tracks of one stream concurrently and asserts each media playlist
// contains only that track's fragments, the master playlist only references initialized tracks, and every playlist is
// always complete and parseable.
func TestConcurrentMultiTrackIsolation(t *testing.T) {
	vol := newTestVolume(t)
	a, _ := runManifest(t, vol)

	p := cmaftest.NewPresentation(streamName, 300)

	type spec struct {
		set, name, handler string
		n                  int
		trk                *media.Track
	}
	specs := []*spec{
		{set: "video", name: "v-hd", handler: "vide", n: 12},
		{set: "video", name: "v-sd", handler: "vide", n: 9},
		{set: "audio", name: "a-en", handler: "soun", n: 7},
	}

	// build the presentation model up front (the app does this under the presentation lock); only event publishing is
	// exercised concurrently below.
	for _, s := range specs {
		s.trk = cmaftest.BuildTrack(p, s.set, s.name, s.handler)
	}

	var wg sync.WaitGroup
	for _, s := range specs {
		s := s
		wg.Go(func() {
			a.EventStream().Pub(initEvent(p, s.trk))
			for i := 0; i < s.n; i++ {
				a.EventStream().Pub(fragmentEvent(p, s.trk, "frag-"+strconv.Itoa(i)+".m4s"))
			}
		})
	}
	wg.Wait()

	for _, s := range specs {
		content := waitForCount(t, vol, mediaPlaylistPath(p, s.trk), "#EXTINF", s.n)
		assertPlaylistParseable(t, content)
		if !strings.Contains(content, "#EXT-X-MAP:URI=\"init.mp4\"") {
			t.Fatalf("track %s media playlist missing init map:\n%s", s.name, content)
		}
		// only this track's own fragment names appear
		for i := 0; i < s.n; i++ {
			if !strings.Contains(content, "frag-"+strconv.Itoa(i)+".m4s") {
				t.Fatalf("track %s playlist missing frag-%d:\n%s", s.name, i, content)
			}
		}
	}

	// master playlist references all and only initialized tracks
	master := waitForFile(t, vol, masterPlaylistPath())
	assertPlaylistParseable(t, master)
	for _, s := range specs {
		uri := s.set + "/" + s.name + "/index.m3u8"
		if !strings.Contains(master, uri) {
			t.Fatalf("master playlist missing track %q:\n%s", uri, master)
		}
	}
	if !strings.Contains(master, "TYPE=AUDIO") || !strings.Contains(master, "EXT-X-STREAM-INF") {
		t.Fatalf("master playlist missing audio/video entries:\n%s", master)
	}

	// repeated reads always return a fully parseable playlist
	for i := 0; i < 20; i++ {
		for _, s := range specs {
			assertPlaylistParseable(t, readFile(t, vol, mediaPlaylistPath(p, s.trk)))
		}
		assertPlaylistParseable(t, readFile(t, vol, masterPlaylistPath()))
	}
}

// TestWriteFailureRecovery makes playlist writes fail for a while, then restores the healthy volume. Failed writes
// must be aborted (no corrupt/locked file) and the next successful commit must rebuild a correct, complete playlist.
func TestWriteFailureRecovery(t *testing.T) {
	healthy := newTestVolume(t)
	failing := &faultVolume{Volume: healthy}

	a, _ := runManifest(t, failing)

	p := cmaftest.NewPresentation(streamName, 400)
	trk := cmaftest.BuildTrack(p, "video", "v1", "vide")
	mediaPath := mediaPlaylistPath(p, trk)

	// a healthy init + first fragment establish the master and media playlists
	failing.setFailWrites(false)
	a.EventStream().Pub(initEvent(p, trk))
	a.EventStream().Pub(fragmentEvent(p, trk, "frag-0.m4s"))
	media := waitForCount(t, healthy, mediaPath, "#EXTINF", 1)
	assertPlaylistParseable(t, media)
	assertPlaylistParseable(t, waitForFile(t, healthy, masterPlaylistPath()))

	// now make every playlist write fail; the in-memory state keeps growing but nothing corrupt is published
	failing.setFailWrites(true)
	a.EventStream().Pub(fragmentEvent(p, trk, "frag-1000.m4s"))
	time.Sleep(80 * time.Millisecond)
	// the previously committed playlist must remain intact and parseable (no half-written overwrite)
	assertPlaylistParseable(t, readFile(t, healthy, mediaPath))
	if strings.Count(readFile(t, healthy, mediaPath), "#EXTINF") != 1 {
		t.Fatal("failed write must not modify the already committed playlist")
	}

	// restore healthy behavior; the next commit rebuilds the complete playlist from in-memory state
	failing.setFailWrites(false)
	a.EventStream().Pub(fragmentEvent(p, trk, "frag-2000.m4s"))
	media = waitForCount(t, healthy, mediaPath, "#EXTINF", 3)
	assertPlaylistParseable(t, media)
	for _, name := range []string{"frag-0.m4s", "frag-1000.m4s", "frag-2000.m4s"} {
		if !strings.Contains(media, name) {
			t.Fatalf("recovered playlist missing %s:\n%s", name, media)
		}
	}

	// a further failure/recovery cycle must still work (proves the writer was never left locked)
	failing.setFailWrites(true)
	a.EventStream().Pub(fragmentEvent(p, trk, "frag-3000.m4s"))
	time.Sleep(80 * time.Millisecond)
	failing.setFailWrites(false)
	a.EventStream().Pub(fragmentEvent(p, trk, "frag-4000.m4s"))
	media = waitForCount(t, healthy, mediaPath, "#EXTINF", 5)
	assertPlaylistParseable(t, media)
}

// ---------------------------------------------------------------------------
// fault-injecting volume: writers fail Write/Commit while failWrites is set
// ---------------------------------------------------------------------------

var errInjectedWrite = errors.New("injected write failure")

type faultVolume struct {
	volume.Volume
	mu         sync.Mutex
	failWrites bool
}

func (v *faultVolume) setFailWrites(b bool) {
	v.mu.Lock()
	v.failWrites = b
	v.mu.Unlock()
}

func (v *faultVolume) OpenCreate(p string) (volume.File, error) {
	f, err := v.Volume.OpenCreate(p)
	if err != nil {
		return nil, err
	}
	return &faultFile{File: f, vol: v}, nil
}

func (v *faultVolume) Open(p string) (volume.File, error) {
	f, err := v.Volume.Open(p)
	if err != nil {
		return nil, err
	}
	return &faultFile{File: f, vol: v}, nil
}

type faultFile struct {
	volume.File
	vol *faultVolume
}

func (f *faultFile) AcquireWriter(inPlace bool) (volume.FileWriter, error) {
	fw, err := f.File.AcquireWriter(inPlace)
	if err != nil {
		return nil, err
	}
	return &faultWriter{FileWriter: fw, file: f}, nil
}

// faultWriter delegates to the real writer but makes Write fail while the volume is in failure mode. Abort always
// works so the app can release the lock and discard the partial temporary content.
type faultWriter struct {
	volume.FileWriter
	file *faultFile
}

func (w *faultWriter) Write(p []byte) (int, error) {
	w.file.vol.mu.Lock()
	fail := w.file.vol.failWrites
	w.file.vol.mu.Unlock()
	if fail {
		return 0, errInjectedWrite
	}
	return w.FileWriter.Write(p)
}
