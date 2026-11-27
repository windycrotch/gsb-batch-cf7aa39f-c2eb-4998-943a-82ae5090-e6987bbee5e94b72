package nexushls

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/hvantoan/nexushls/pkg/playlist"
)

// ----- test server ----------------------------------------------------------

type recoveryTestServer struct {
	mu sync.Mutex

	playlistBytes  []byte
	playlistCalls  int
	segmentPayload map[string][]byte
	requestedSegs  []string
	requestedParts []string

	// playlistGate, when non-nil, blocks every HTTP playlist request until
	// the channel is closed. The loop's first segment pull uses the in-memory
	// starter playlist, so arming the gate freezes the loop at its first
	// reload point, before any further segment is pulled. A test releases a
	// single blocked reload via releaseOnePlaylistReload(), which closes the
	// current channel and immediately installs a fresh one, so only the
	// request already waiting (or the next one) proceeds.
	playlistGate     chan struct{}
	playlistRequests int

	// hintGate, when non-nil, makes the second and following preload hint
	// requests block while the channel is open and return 404 once it is
	// closed. The first request always goes through. It models a low-latency
	// server holding the long-running hint request, then answering 404 when
	// the hinted part is dropped.
	hintGate     chan struct{}
	hintRequests int
}

func (s *recoveryTestServer) setPlaylist(pl *playlist.Media) {
	buf, err := pl.Marshal()
	if err != nil {
		panic(err)
	}

	s.mu.Lock()
	s.playlistBytes = buf
	s.mu.Unlock()
}

func (s *recoveryTestServer) snapshot() ([]string, []string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.requestedSegs...),
		append([]string(nil), s.requestedParts...),
		s.playlistCalls
}

// releaseOnePlaylistReload unblocks exactly one blocked playlist reload and
// re-arms the gate so the following reload blocks again.
func (s *recoveryTestServer) releaseOnePlaylistReload() {
	s.mu.Lock()
	old := s.playlistGate
	s.playlistGate = make(chan struct{})
	s.mu.Unlock()
	close(old)
}

// waitForPlaylistRequest blocks until at least n playlist HTTP requests have
// arrived, including one currently held by the gate (the gate is armed).
func (s *recoveryTestServer) waitForPlaylistRequest(t *testing.T, n int) {
	t.Helper()

	waitFor(t, "playlist request to be held", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.playlistRequests >= n
	})
}

func (s *recoveryTestServer) handler(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path

	switch {
	case name == "/stream.m3u8":
		s.mu.Lock()
		s.playlistCalls++
		s.playlistRequests++
		gate := s.playlistGate
		s.mu.Unlock()

		if gate != nil {
			select {
			case <-gate:
			case <-r.Context().Done():
				return
			}
		}

		// read the playlist only after the gate is released, so a request
		// held during a window change returns the fresh playlist.
		s.mu.Lock()
		buf := s.playlistBytes
		s.mu.Unlock()

		w.Header().Set("Content-Type", `application/vnd.apple.mpegurl`)
		w.WriteHeader(http.StatusOK)
		w.Write(buf)

	case name == "/part6" || name == "/part9":
		s.mu.Lock()
		s.requestedParts = append(s.requestedParts, name)
		s.hintRequests++
		block := s.hintGate != nil && s.hintRequests > 1
		payload := s.segmentPayload[name]
		gate := s.hintGate
		s.mu.Unlock()

		if block {
			// hold the long-running request like a blocking low-latency
			// server, then answer 404 once the hinted part is dropped.
			select {
			case <-gate:
			case <-r.Context().Done():
				return
			}
			w.WriteHeader(http.StatusNotFound)
			return
		}

		w.WriteHeader(http.StatusOK)
		w.Write(payload)

	default:
		s.mu.Lock()
		s.requestedSegs = append(s.requestedSegs, name)
		payload := s.segmentPayload[name]
		s.mu.Unlock()

		w.WriteHeader(http.StatusOK)
		w.Write(payload)
	}
}

// ----- helpers --------------------------------------------------------------

func recoveryPlaylist(mediaSeq int, count int) *playlist.Media {
	segs := make([]*playlist.MediaSegment, count)
	for i := 0; i < count; i++ {
		segs[i] = &playlist.MediaSegment{
			Duration: 1 * time.Second,
			URI:      fmt.Sprintf("/seg%d.ts", mediaSeq+i),
		}
	}

	return &playlist.Media{
		Version:        3,
		TargetDuration: 4,
		MediaSequence:  mediaSeq,
		Segments:       segs,
	}
}

func recoveryLowLatencyPlaylist(mediaSeq int, count int, hintURI string) *playlist.Media {
	pl := recoveryPlaylist(mediaSeq, count)
	pl.Version = 9
	pl.ServerControl = &playlist.MediaServerControl{
		CanBlockReload: true,
	}
	pl.PreloadHint = &playlist.MediaPreloadHint{
		URI: hintURI,
	}
	return pl
}

func seedPayloads(serverState *recoveryTestServer, pl *playlist.Media) {
	for _, seg := range pl.Segments {
		serverState.segmentPayload[seg.URI] = []byte("payload-" + seg.URI)
	}
}

func newRecoveryDownloader(
	t *testing.T,
	srv *httptest.Server,
	firstPlaylist *playlist.Media,
) *clientStreamDownloader {
	t.Helper()

	u, err := url.Parse(srv.URL + "/stream.m3u8")
	require.NoError(t, err)

	return &clientStreamDownloader{
		httpClient:               srv.Client(),
		onRequest:                func(_ *http.Request) {},
		onDownloadStreamPlaylist: func(_ string) {},
		onDownloadSegment:        func(_ string) {},
		onDownloadPart:           func(_ string) {},
		onDecodeError:            func(_ error) {},
		playlistURL:              u,
		firstPlaylist:            firstPlaylist,
	}
}

// drainQueue pulls everything pushed to the queue, simulating the stream
// processor consuming segments without actually decoding them.
func drainQueue(ctx context.Context, q *clientSegmentQueue, out chan<- *segmentData) {
	for {
		seg, ok := q.pull(ctx)
		if !ok {
			return
		}
		select {
		case out <- seg:
		case <-ctx.Done():
			return
		}
	}
}

// startRunLoop runs the download loop in a goroutine and returns the channel
// on which its result is delivered.
func startRunLoop(d *clientStreamDownloader, ctx context.Context) chan error {
	d.segmentQueue = &clientSegmentQueue{}
	d.segmentQueue.initialize()

	errChan := make(chan error, 1)
	go func() {
		errChan <- d.runLoop(ctx, d.firstPlaylist)
	}()
	return errChan
}

// waitFor waits until cond returns true, failing the test after a timeout.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// requireLoopRunning fails the test immediately if the run loop has already
// returned, so waits surface the real error instead of a generic timeout.
func requireLoopRunning(t *testing.T, errChan chan error) {
	t.Helper()

	select {
	case err := <-errChan:
		t.Fatalf("run loop exited unexpectedly: %v", err)
	default:
	}
}

func waitForRecoveryEvent(t *testing.T, events *[]ClientRecoveryEvent, mu *sync.Mutex, n int) {
	t.Helper()

	waitFor(t, fmt.Sprintf("%d recovery event(s)", n), func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(*events) >= n
	})
}

// ----- tests ----------------------------------------------------------------

// With 6 segments the first live pick (inverse position 3, index len-3=3)
// is sequence #3.

func TestClientStreamDownloaderTraditionalContinuation(t *testing.T) {
	serverState := &recoveryTestServer{
		segmentPayload: map[string][]byte{},
	}

	first := recoveryPlaylist(0, 6)
	seedPayloads(serverState, first)
	// freeze the loop at the first playlist reload, after the first pull
	serverState.playlistGate = make(chan struct{})
	serverState.setPlaylist(first)

	srv := httptest.NewServer(http.HandlerFunc(serverState.handler))
	defer srv.Close()

	d := newRecoveryDownloader(t, srv, first)

	ctx, ctxCancel := context.WithCancel(context.Background())
	defer ctxCancel()

	errChan := startRunLoop(d, ctx)

	consumed := make(chan *segmentData, 32)
	go drainQueue(ctx, d.segmentQueue, consumed)

	waitFor(t, "first segment delivered", func() bool {
		return len(consumed) >= 1
	})

	// the loop is held on its first playlist reload; roll the window and
	// release exactly one reload
	serverState.waitForPlaylistRequest(t, 1)
	second := recoveryPlaylist(1, 6)
	seedPayloads(serverState, second)
	serverState.setPlaylist(second)
	serverState.releaseOnePlaylistReload()

	waitFor(t, "continuation after playlist roll", func() bool {
		return len(consumed) >= 2
	})
	requireLoopRunning(t, errChan)

	seg := <-consumed
	require.Equal(t, []byte("payload-/seg3.ts"), seg.payload)
	seg = <-consumed
	require.Equal(t, []byte("payload-/seg4.ts"), seg.payload)

	requestedSegs, _, _ := serverState.snapshot()
	require.Equal(t, []string{"/seg3.ts", "/seg4.ts"}, requestedSegs)
	require.Equal(t, 4, *d.curSegmentID)

	ctxCancel()
	select {
	case err := <-errChan:
		// blocked either in a playlist wait or in the held playlist request,
		// whose context is canceled directly.
		require.Error(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("runLoop did not stop after cancellation")
	}
}

func TestClientStreamDownloaderSegmentSlidOutRealigns(t *testing.T) {
	serverState := &recoveryTestServer{
		segmentPayload: map[string][]byte{},
	}

	first := recoveryPlaylist(0, 6)
	seedPayloads(serverState, first)
	// block every playlist reload; the test releases exactly one at a time.
	serverState.playlistGate = make(chan struct{})
	serverState.setPlaylist(first)

	srv := httptest.NewServer(http.HandlerFunc(serverState.handler))
	defer srv.Close()

	var events []ClientRecoveryEvent
	var eventsMu sync.Mutex

	d := newRecoveryDownloader(t, srv, first)
	d.onRecovery = func(ev ClientRecoveryEvent) {
		eventsMu.Lock()
		events = append(events, ev)
		eventsMu.Unlock()
	}

	ctx, ctxCancel := context.WithCancel(context.Background())
	defer ctxCancel()

	errChan := startRunLoop(d, ctx)

	consumed := make(chan *segmentData, 32)
	go drainQueue(ctx, d.segmentQueue, consumed)

	// consume segment #3 (first pick from the starter playlist); the loop is
	// now blocked on its first playlist reload.
	waitFor(t, "first segment delivered", func() bool {
		return len(consumed) >= 1
	})
	<-consumed
	serverState.waitForPlaylistRequest(t, 1)

	// the window jumps past the next expected segment (#4): it slid out, then
	// release exactly one reload so the loop observes the new window.
	slid := recoveryPlaylist(10, 6)
	seedPayloads(serverState, slid)
	serverState.setPlaylist(slid)
	serverState.releaseOnePlaylistReload()

	waitForRecoveryEvent(t, &events, &eventsMu, 1)
	requireLoopRunning(t, errChan)

	waitFor(t, "segment after realignment delivered", func() bool {
		return len(consumed) >= 1
	})
	seg := <-consumed
	require.Equal(t, []byte("payload-/seg10.ts"), seg.payload)

	eventsMu.Lock()
	require.Len(t, events, 1)
	ev := events[0]
	eventsMu.Unlock()

	require.Equal(t, ClientRecoveryRealign, ev.Type)
	require.Equal(t, 10, ev.MediaSequence)
	require.NotNil(t, ev.FromSegmentID)
	require.Equal(t, 4, *ev.FromSegmentID)
	require.NotNil(t, ev.ToSegmentID)
	require.Equal(t, 10, *ev.ToSegmentID)

	requestedSegs, _, _ := serverState.snapshot()
	// #3 delivered before the jump; #4..#9 are gone; #10 is first after realign
	require.Equal(t, []string{"/seg3.ts", "/seg10.ts"}, requestedSegs)
	require.Equal(t, 10, *d.curSegmentID)

	// continuing after realignment keeps sequence numbers aligned: roll the
	// window to #11..#16 and release one more reload, once the loop is held.
	serverState.waitForPlaylistRequest(t, 2)
	next := recoveryPlaylist(11, 6)
	seedPayloads(serverState, next)
	serverState.setPlaylist(next)
	serverState.releaseOnePlaylistReload()

	waitFor(t, "segment after continued playback delivered", func() bool {
		return len(consumed) >= 1
	})
	seg = <-consumed
	require.Equal(t, []byte("payload-/seg11.ts"), seg.payload)
	require.Equal(t, 11, *d.curSegmentID)

	// no further recovery event happened during normal continuation
	eventsMu.Lock()
	require.Len(t, events, 1)
	eventsMu.Unlock()

	ctxCancel()
	select {
	case err := <-errChan:
		require.Error(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("runLoop did not stop after cancellation")
	}
}

func TestClientStreamDownloaderNotReadyWaitsThenContinues(t *testing.T) {
	serverState := &recoveryTestServer{
		segmentPayload: map[string][]byte{},
	}

	// window #0..#3: the first live pick (inverse position 3, index len-3=1)
	// is #1. Hold the loop at the first playlist reload, then shrink the
	// window so target #2 is beyond the end and not ready yet.
	waiting := recoveryPlaylist(0, 4)
	seedPayloads(serverState, waiting)
	serverState.playlistGate = make(chan struct{})
	serverState.setPlaylist(waiting)

	srv := httptest.NewServer(http.HandlerFunc(serverState.handler))
	defer srv.Close()

	var events []ClientRecoveryEvent
	var eventsMu sync.Mutex

	d := newRecoveryDownloader(t, srv, waiting)
	d.onRecovery = func(ev ClientRecoveryEvent) {
		eventsMu.Lock()
		events = append(events, ev)
		eventsMu.Unlock()
	}

	ctx, ctxCancel := context.WithCancel(context.Background())
	defer ctxCancel()

	errChan := startRunLoop(d, ctx)

	consumed := make(chan *segmentData, 32)
	go drainQueue(ctx, d.segmentQueue, consumed)

	waitFor(t, "first segment delivered", func() bool {
		return len(consumed) >= 1
	})
	<-consumed // #1

	// the second playlist request is held; shrink the window so target #2
	// is not listed, then release the held request
	shrunk := recoveryPlaylist(0, 2)
	serverState.setPlaylist(shrunk)
	close(serverState.playlistGate)

	// the loop must now reload the playlist repeatedly while #2 is missing,
	// instead of terminating.
	waitFor(t, "playlist reloads while waiting for the next segment", func() bool {
		_, _, calls := serverState.snapshot()
		return calls >= 3
	})
	requireLoopRunning(t, errChan)

	eventsMu.Lock()
	require.Empty(t, events) // not-ready is not a recovery event
	eventsMu.Unlock()

	// the window grows: #2 becomes available while #0..#1 stay listed
	ready := recoveryPlaylist(0, 3)
	seedPayloads(serverState, ready)
	serverState.setPlaylist(ready)

	waitFor(t, "segment after wait delivered", func() bool {
		return len(consumed) >= 1
	})
	seg := <-consumed
	require.Equal(t, []byte("payload-/seg2.ts"), seg.payload)
	require.Equal(t, 2, *d.curSegmentID)

	ctxCancel()
	select {
	case err := <-errChan:
		require.EqualError(t, err, "terminated")
	case <-time.After(2 * time.Second):
		t.Fatal("runLoop did not stop after cancellation")
	}
}

func TestClientStreamDownloaderPreloadHintDisappearsAndRestores(t *testing.T) {
	serverState := &recoveryTestServer{
		segmentPayload: map[string][]byte{},
	}

	first := recoveryLowLatencyPlaylist(0, 6, "/part6")
	seedPayloads(serverState, first)
	serverState.segmentPayload["/part6"] = []byte("hint-payload-6")
	// the second and following hint requests block until the gate is closed,
	// so the loop cannot pull the same hint twice while the test arranges
	// the window.
	serverState.hintGate = make(chan struct{})
	serverState.setPlaylist(first)

	srv := httptest.NewServer(http.HandlerFunc(serverState.handler))
	defer srv.Close()

	var events []ClientRecoveryEvent
	var eventsMu sync.Mutex

	d := newRecoveryDownloader(t, srv, first)
	d.onRecovery = func(ev ClientRecoveryEvent) {
		eventsMu.Lock()
		events = append(events, ev)
		eventsMu.Unlock()
	}

	ctx, ctxCancel := context.WithCancel(context.Background())
	defer ctxCancel()

	errChan := startRunLoop(d, ctx)

	consumed := make(chan *segmentData, 32)
	go drainQueue(ctx, d.segmentQueue, consumed)

	// first preload hint pulled and delivered
	waitFor(t, "preload hint delivered", func() bool {
		return len(consumed) >= 1
	})
	hintSeg := <-consumed
	require.Equal(t, []byte("hint-payload-6"), hintSeg.payload)
	require.Equal(t, 6, *d.curSegmentID)

	// the loop is now blocked inside the second hint request. Make the hint
	// disappear (segment #6 is complete in the playlist) and release the
	// blocked request with a 404.
	waitFor(t, "second hint request blocked", func() bool {
		_, parts, _ := serverState.snapshot()
		return len(parts) >= 2
	})

	degraded := recoveryPlaylist(0, 7)
	seedPayloads(serverState, degraded)
	serverState.setPlaylist(degraded)
	close(serverState.hintGate)

	waitForRecoveryEvent(t, &events, &eventsMu, 1)
	requireLoopRunning(t, errChan)

	// the window rolls so that #7 (the next target after the hinted #6)
	// becomes available through the regular path
	rolled := recoveryPlaylist(1, 7)
	seedPayloads(serverState, rolled)
	serverState.setPlaylist(rolled)

	waitFor(t, "regular segment after degrade delivered", func() bool {
		return len(consumed) >= 1
	})
	seg := <-consumed
	// #6 was already delivered through the hint: pulling must resume at #7,
	// never pushing #6 again.
	require.Equal(t, []byte("payload-/seg7.ts"), seg.payload)
	require.Equal(t, 7, *d.curSegmentID)

	eventsMu.Lock()
	require.Equal(t, ClientRecoveryDegrade, events[0].Type)
	require.Equal(t, 0, events[0].MediaSequence)
	require.NotNil(t, events[0].FromSegmentID)
	require.Equal(t, 6, *events[0].FromSegmentID)
	eventsMu.Unlock()

	// the first hint request delivered data, the second one was held and
	// answered with 404 when the hint was dropped.
	_, requestedParts, _ := serverState.snapshot()
	require.Equal(t, []string{"/part6", "/part6"}, requestedParts)

	// regular pulling keeps working after the window rolls again
	rolled2 := recoveryPlaylist(2, 7)
	seedPayloads(serverState, rolled2)
	serverState.setPlaylist(rolled2)

	waitFor(t, "second regular segment delivered", func() bool {
		return len(consumed) >= 1
	})
	seg = <-consumed
	require.Equal(t, []byte("payload-/seg8.ts"), seg.payload)

	// hint reappears on the current window (#2..#8): low-latency pulling is
	// restored. Re-arm the gate so the first part9 request goes through while
	// any repeat request blocks (it will be canceled when the test ends).
	serverState.mu.Lock()
	serverState.hintGate = make(chan struct{})
	serverState.hintRequests = 0
	serverState.mu.Unlock()

	restored := recoveryLowLatencyPlaylist(2, 7, "/part9")
	seedPayloads(serverState, restored)
	serverState.segmentPayload["/part9"] = []byte("hint-payload-9")
	serverState.setPlaylist(restored)

	waitForRecoveryEvent(t, &events, &eventsMu, 2)
	requireLoopRunning(t, errChan)

	waitFor(t, "preload hint after restore delivered", func() bool {
		return len(consumed) >= 1
	})
	hintSeg = <-consumed
	require.Equal(t, []byte("hint-payload-9"), hintSeg.payload)
	require.Equal(t, 9, *d.curSegmentID)

	eventsMu.Lock()
	require.Equal(t, ClientRecoveryRestore, events[1].Type)
	require.Equal(t, 2, events[1].MediaSequence)
	eventsMu.Unlock()

	// no segment was ever pushed twice: the second part6 request returned
	// 404 and never reached the queue, the complete #6 segment was never
	// pulled through the regular path, and part9 was delivered at most once.
	requestedSegs, requestedParts, _ := serverState.snapshot()
	require.NotContains(t, requestedSegs, "/seg6.ts")
	require.Equal(t, "/part6", requestedParts[0])
	require.Equal(t, "/part6", requestedParts[1])
	require.Equal(t, "/part9", requestedParts[2])
	for i := 3; i < len(requestedParts); i++ {
		require.Equal(t, "/part9", requestedParts[i]) // blocked repeats, never delivered
	}

	ctxCancel()
	select {
	case err := <-errChan:
		// the loop is either blocked in a playlist wait ("terminated") or in
		// the held part9 HTTP request, whose context is canceled directly.
		require.Error(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("runLoop did not stop after cancellation")
	}
}

func TestClientStreamDownloaderCancelWhileWaitingNotReady(t *testing.T) {
	serverState := &recoveryTestServer{
		segmentPayload: map[string][]byte{},
	}

	// target #3 is beyond the window end and never becomes available
	waiting := recoveryPlaylist(0, 3)
	seedPayloads(serverState, waiting)
	serverState.setPlaylist(waiting)

	srv := httptest.NewServer(http.HandlerFunc(serverState.handler))
	defer srv.Close()

	d := newRecoveryDownloader(t, srv, waiting)

	// make the downloader expect #3 next
	id := 2
	d.curSegmentID = &id

	ctx, ctxCancel := context.WithCancel(context.Background())
	errChan := startRunLoop(d, ctx)

	// let it enter the not-ready waiting loop at least once
	waitFor(t, "playlist reloads while waiting", func() bool {
		_, _, calls := serverState.snapshot()
		return calls >= 2
	})

	ctxCancel()
	select {
	case err := <-errChan:
		require.EqualError(t, err, "terminated")
	case <-time.After(2 * time.Second):
		t.Fatal("runLoop did not stop after cancellation while waiting")
	}

	requestedSegs, _, _ := serverState.snapshot()
	require.Empty(t, requestedSegs) // no download was started while waiting
}

func TestClientStreamDownloaderCancelInLowLatency(t *testing.T) {
	serverState := &recoveryTestServer{
		segmentPayload: map[string][]byte{},
	}

	first := recoveryLowLatencyPlaylist(0, 6, "/part6")
	seedPayloads(serverState, first)
	serverState.segmentPayload["/part6"] = []byte("hint-payload-6")
	serverState.setPlaylist(first)

	srv := httptest.NewServer(http.HandlerFunc(serverState.handler))
	defer srv.Close()

	d := newRecoveryDownloader(t, srv, first)

	ctx, ctxCancel := context.WithCancel(context.Background())
	errChan := startRunLoop(d, ctx)

	consumed := make(chan *segmentData, 32)
	go drainQueue(ctx, d.segmentQueue, consumed)

	waitFor(t, "preload hint delivered", func() bool {
		return len(consumed) >= 1
	})
	<-consumed

	ctxCancel()
	select {
	case err := <-errChan:
		// context cancellation ends the next blocking request or the playlist wait
		require.Error(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("low-latency loop did not stop after cancellation")
	}
}

func TestFillSegmentQueueRealignUnit(t *testing.T) {
	serverState := &recoveryTestServer{
		segmentPayload: map[string][]byte{},
	}

	first := recoveryPlaylist(0, 6)
	seedPayloads(serverState, first)

	srv := httptest.NewServer(http.HandlerFunc(serverState.handler))
	defer srv.Close()

	var events []ClientRecoveryEvent

	d := newRecoveryDownloader(t, srv, first)
	d.onRecovery = func(ev ClientRecoveryEvent) {
		events = append(events, ev)
	}

	d.segmentQueue = &clientSegmentQueue{}
	d.segmentQueue.initialize()

	ctx, ctxCancel := context.WithCancel(context.Background())
	defer ctxCancel()

	// simulate a player that already delivered #3 and now finds the window
	// moved to #5..#8, so target #4 has slid out
	id := 3
	d.curSegmentID = &id

	slid := recoveryPlaylist(5, 4)
	seedPayloads(serverState, slid)

	err := d.fillSegmentQueue(ctx, slid)
	require.NoError(t, err)

	require.Len(t, events, 1)
	require.Equal(t, ClientRecoveryRealign, events[0].Type)
	require.Equal(t, 4, *events[0].FromSegmentID)
	require.Equal(t, 5, *events[0].ToSegmentID)
	require.Equal(t, 5, *d.curSegmentID)

	seg, ok := d.segmentQueue.pull(ctx)
	require.True(t, ok)
	require.Equal(t, []byte("payload-/seg5.ts"), seg.payload)

	// not-ready case returns the sentinel and pushes nothing: the queue is
	// still empty after the pull above.
	waiting := recoveryPlaylist(0, 3)
	id = 2
	d.curSegmentID = &id
	err = d.fillSegmentQueue(ctx, waiting)
	require.ErrorIs(t, err, errSegmentNotReady)

	d.segmentQueue.mutex.Lock()
	require.Empty(t, d.segmentQueue.queue)
	d.segmentQueue.mutex.Unlock()
}
