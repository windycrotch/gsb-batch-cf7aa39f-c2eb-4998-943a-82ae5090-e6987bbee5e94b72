package cmd

import (
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/alfg/ffmpegd/ffmpeg"
	"github.com/gorilla/websocket"
)

// fakeRunner stands in for ffmpeg/ffprobe so the daemon's concurrency behaviour
// can be tested without the binaries installed. Each phase can block on a gate
// until the test releases it, which makes queued/probing/encoding deterministic.
type fakeRunner struct {
	mu sync.Mutex

	probeBlock chan struct{} // Closed to let Probe return.
	runBlock   chan struct{} // Closed to let RunEncode finish.
	passes     int

	probeStarted chan struct{}
	runStarted   chan struct{}
	cancelledCh  chan struct{}
	cancelled    bool
	probeErr     error
	runErr       error
	createOutput string // File written on a successful run.
	progress     ffmpeg.Progress
}

func newFakeRunner() *fakeRunner {
	return &fakeRunner{
		probeBlock:   make(chan struct{}),
		runBlock:     make(chan struct{}),
		passes:       1,
		probeStarted: make(chan struct{}),
		runStarted:   make(chan struct{}),
		cancelledCh:  make(chan struct{}),
		progress:     ffmpeg.Progress{Pass: 1, Passes: 1, Frame: 1, OutTimeUS: 1_000_000},
	}
}

func (f *fakeRunner) Probe(input string) (*ffmpeg.FFProbeResponse, error) {
	closeOnce(f.probeStarted)
	if f.probeBlock != nil {
		// A cancel unblocks the phase the way killing ffprobe would.
		select {
		case <-f.probeBlock:
		case <-f.cancelledCh:
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cancelled {
		return nil, ffmpeg.ErrCancelled
	}
	if f.probeErr != nil {
		return nil, f.probeErr
	}
	return &ffmpeg.FFProbeResponse{}, nil
}

func (f *fakeRunner) NewEncode(input, output, payload string) (*ffmpeg.Encode, error) {
	// Use the real builder so payload errors and two-pass bookkeeping are
	// exercised; the args inside are never executed.
	return ffmpeg.NewEncode(input, output, payload)
}

func (f *fakeRunner) RunEncode(e *ffmpeg.Encode) error {
	closeOnce(f.runStarted)
	if f.runBlock != nil {
		select {
		case <-f.runBlock:
		case <-f.cancelledCh:
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cancelled {
		return ffmpeg.ErrCancelled
	}
	if f.runErr != nil {
		return f.runErr
	}
	if f.createOutput != "" {
		if err := os.WriteFile(f.createOutput, []byte("partial"), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeRunner) Cancel() {
	f.mu.Lock()
	if !f.cancelled {
		f.cancelled = true
		close(f.cancelledCh)
	}
	f.mu.Unlock()
}

func (f *fakeRunner) Progress() ffmpeg.Progress {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.progress
}

// isCancelled reports whether Cancel was invoked.
func (f *fakeRunner) isCancelled() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cancelled
}

func closeOnce(ch chan struct{}) {
	select {
	case <-ch:
	default:
		close(ch)
	}
}

// runnerRegistry collects every fake runner a daemon creates, safely across
// the worker and test goroutines.
type runnerRegistry struct {
	mu      sync.Mutex
	runners []*fakeRunner
}

func (r *runnerRegistry) add(fr *fakeRunner) {
	r.mu.Lock()
	r.runners = append(r.runners, fr)
	r.mu.Unlock()
}

func (r *runnerRegistry) at(n int) (*fakeRunner, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n < len(r.runners) {
		return r.runners[n], true
	}
	return nil, false
}

func (r *runnerRegistry) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.runners)
}

// testDaemon builds a daemon wired to fakes, with a fast progress ticker.
// The returned registry records every runner so tests can drive each phase.
func testDaemon(t *testing.T) (*daemon, *httptest.Server, *runnerRegistry) {
	t.Helper()
	d := newDaemon()
	d.progressInterval = 5 * time.Millisecond

	reg := &runnerRegistry{}
	d.newRunner = func() encodeRunner {
		fr := newFakeRunner()
		reg.add(fr)
		return fr
	}
	d.start()

	srv := httptest.NewServer(http.HandlerFunc(d.handleWS))
	t.Cleanup(srv.Close)
	return d, srv, reg
}

// runnerAt returns the fake runner for the nth job, waiting for it to exist.
func runnerAt(t *testing.T, reg *runnerRegistry, n int) *fakeRunner {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if fr, ok := reg.at(n); ok {
			return fr
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("runner %d was never created", n)
	return nil
}

func dialWS(t *testing.T, srv *httptest.Server) *websocket.Conn {
	t.Helper()
	url := "ws" + trimPrefix(srv.URL, "http") + "/ws"
	conn, _, err := websocket.DefaultDialer.Dial(url, http.Header{"Origin": []string{allowedOrigins[0]}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func trimPrefix(s, prefix string) string {
	if len(s) >= len(prefix) && s[:len(prefix)] == prefix {
		return s[len(prefix):]
	}
	return s
}

func sendMsg(t *testing.T, conn *websocket.Conn, m Message) {
	t.Helper()
	if err := conn.WriteJSON(m); err != nil {
		t.Fatalf("write: %v", err)
	}
}

// collector drains a connection continuously so the server's writes never hit
// gorilla's per-connection buffered-write limit. Frames are retained for
// assertions; use readStatus/waitForStatus on the collector rather than the
// raw connection.
type collector struct {
	t      *testing.T
	conn   *websocket.Conn
	mu     sync.Mutex
	frames []Status
	closed bool
	done   chan struct{}
}

func newCollector(t *testing.T, conn *websocket.Conn) *collector {
	c := &collector{t: t, conn: conn, done: make(chan struct{})}
	go c.loop()
	return c
}

func (c *collector) loop() {
	// A connection that fails permanently makes every later ReadJSON panic;
	// stop the collector at that point instead of crashing the test process.
	defer func() {
		_ = recover()
		close(c.done)
	}()
	for {
		c.conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		var s Status
		if err := c.conn.ReadJSON(&s); err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				c.mu.Lock()
				closed := c.closed
				c.mu.Unlock()
				if closed {
					return
				}
				continue
			}
			return
		}
		c.mu.Lock()
		c.frames = append(c.frames, s)
		c.mu.Unlock()
	}
}

func (c *collector) stop() []Status {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.conn.SetReadDeadline(time.Now())
	<-c.done
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Status(nil), c.frames...)
}

func (c *collector) all() []Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Status(nil), c.frames...)
}

// waitForStatus blocks until a frame matching pred arrives, returning it.
func (c *collector) waitForStatus(what string, pred func(Status) bool) Status {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		for _, s := range c.frames {
			if pred(s) {
				c.mu.Unlock()
				return s
			}
		}
		c.mu.Unlock()
		time.Sleep(2 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for %s; frames=%+v", what, c.all())
	return Status{}
}

// waitTerminal returns the first terminal frame for the given job ID.
func (c *collector) waitTerminal(id string) Status {
	return c.waitForStatus("terminal "+id, func(s Status) bool {
		return s.ID == id && (s.State == stateComplete || s.State == stateFailed || s.State == stateCancelled)
	})
}

// readRaw reads one frame into a generic map (for JobsResponse).
func readRaw(t *testing.T, conn *websocket.Conn) map[string]any {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	var m map[string]any
	if err := conn.ReadJSON(&m); err != nil {
		t.Fatalf("read raw: %v", err)
	}
	return m
}

// waitFor polls until cond is true or the timeout elapses.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func encodeMsg(clientID, input, output string) Message {
	return Message{
		Type:     "encode",
		ClientID: clientID,
		Input:    input,
		Output:   output,
		Payload:  `{}`,
	}
}
