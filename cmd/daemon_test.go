package cmd

import (
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	// Run() is not invoked in tests, so populate the origin allowlist the
	// upgrader and /files CORS checks read.
	allowedOrigins = []string{"http://localhost:8080", "http://127.0.0.1:8080"}
	os.Exit(m.Run())
}

// TestProgressAndCompletionGoOnlyToOwner is the core isolation guarantee: A's
// job events never reach B's connection.
func TestProgressAndCompletionGoOnlyToOwner(t *testing.T) {
	_, srv, runners := testDaemon(t)
	a := dialWS(t, srv)
	b := dialWS(t, srv)

	ca := newCollector(t, a)
	cb := newCollector(t, b)

	sendMsg(t, a, withID(encodeMsg("client-A", "in.mp4", "out-a.mp4"), "job-1"))
	fr := runnerAt(t, runners, 0)
	<-fr.probeStarted
	close(fr.probeBlock) // probe done; run phase starts and blocks
	<-fr.runStarted

	// Give the progress ticker time to emit at least one progress frame.
	time.Sleep(40 * time.Millisecond)
	close(fr.runBlock) // let it complete

	final := ca.waitTerminal("job-1")
	if final.State != stateComplete || final.Percent != 100 {
		t.Fatalf("want completion, got %+v", final)
	}

	gotA := ca.stop()
	gotB := cb.stop()
	var sawProgress bool
	for _, s := range gotA {
		if s.State == stateRunning {
			sawProgress = true
		}
	}
	if !sawProgress {
		t.Errorf("owner never saw progress: %+v", gotA)
	}
	if len(gotB) != 0 {
		t.Fatalf("client B received %d messages for A's job: %+v", len(gotB), gotB)
	}
}

// TestCancelQueuedJob: a cancel while the job is still queued removes it and
// produces an observable cancelled terminal state without ever running ffmpeg.
func TestCancelQueuedJob(t *testing.T) {
	d, srv, runners := testDaemon(t)
	a := dialWS(t, srv)
	ca := newCollector(t, a)

	// Job 1 blocks the single worker, so job 2 stays queued.
	sendMsg(t, a, withID(encodeMsg("client-A", "in1.mp4", "out1.mp4"), "job-1"))
	first := runnerAt(t, runners, 0)
	<-first.probeStarted

	sendMsg(t, a, withID(encodeMsg("client-A", "in2.mp4", "out2.mp4"), "job-2"))
	waitFor(t, "job-2 to be queued", func() bool { return d.queue.size() == 1 })

	sendMsg(t, a, Message{Type: "cancel", ClientID: "client-A", ID: "job-2"})
	cancelled := ca.waitTerminal("job-2")
	if cancelled.State != stateCancelled || !cancelled.Cancelled {
		t.Fatalf("want cancelled terminal for job-2, got %+v", cancelled)
	}
	waitFor(t, "queue slot released", func() bool { return d.queue.size() == 0 })

	// Job 1 must be untouched and still able to finish.
	close(first.probeBlock)
	<-first.runStarted
	close(first.runBlock)
	final := ca.waitTerminal("job-1")
	if final.State != stateComplete {
		t.Fatalf("job-1 should still complete, got %+v", final)
	}
	ca.stop()
}

// TestCancelDuringProbe: cancel while ffprobe is running stops the probe and
// the job ends cancelled.
func TestCancelDuringProbe(t *testing.T) {
	_, srv, runners := testDaemon(t)
	a := dialWS(t, srv)
	ca := newCollector(t, a)

	sendMsg(t, a, withID(encodeMsg("client-A", "in.mp4", "out.mp4"), "job-1"))
	fr := runnerAt(t, runners, 0)
	<-fr.probeStarted // now blocked in the probe phase

	sendMsg(t, a, Message{Type: "cancel", ClientID: "client-A", ID: "job-1"})
	final := ca.waitTerminal("job-1")
	if final.State != stateCancelled {
		t.Fatalf("want cancelled, got %+v", final)
	}
	if !fr.isCancelled() {
		t.Fatal("runner was not cancelled during probe")
	}
	ca.stop()
}

// TestCancelDuringEncode: cancel while ffmpeg is encoding stops the process.
func TestCancelDuringEncode(t *testing.T) {
	_, srv, runners := testDaemon(t)
	a := dialWS(t, srv)
	ca := newCollector(t, a)
	out := t.TempDir() + "/partial.mp4"

	sendMsg(t, a, withID(encodeMsg("client-A", "in.mp4", out), "job-1"))
	fr := runnerAt(t, runners, 0)
	<-fr.probeStarted
	close(fr.probeBlock)
	<-fr.runStarted // now in the encode phase

	sendMsg(t, a, Message{Type: "cancel", ClientID: "client-A", ID: "job-1"})
	final := ca.waitTerminal("job-1")
	if final.State != stateCancelled {
		t.Fatalf("want cancelled, got %+v", final)
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("partial output should be removed, stat err=%v", err)
	}
	ca.stop()
}

// TestCancelOnlyAffectsOwnJobs: B cannot cancel A's running job.
func TestCancelOnlyAffectsOwnJobs(t *testing.T) {
	_, srv, runners := testDaemon(t)
	a := dialWS(t, srv)
	b := dialWS(t, srv)
	ca := newCollector(t, a)
	cb := newCollector(t, b)

	sendMsg(t, a, withID(encodeMsg("client-A", "in.mp4", "out.mp4"), "job-A"))
	fr := runnerAt(t, runners, 0)
	<-fr.probeStarted
	close(fr.probeBlock)
	<-fr.runStarted

	// B tries to cancel A's job by ID.
	sendMsg(t, b, Message{Type: "cancel", ClientID: "client-B", ID: "job-A"})
	denied := cb.waitForStatus("not_found for foreign cancel", func(s Status) bool {
		return s.State == stateNotFound
	})
	if denied.ID != "job-A" {
		t.Fatalf("denial should reference job-A, got %+v", denied)
	}
	if fr.isCancelled() {
		t.Fatal("A's job was cancelled by a different client")
	}

	// B's bare cancel (no active jobs of its own) is also rejected, not A's.
	sendMsg(t, b, Message{Type: "cancel", ClientID: "client-B"})
	cb.waitForStatus("not_found for bare cancel", func(s Status) bool {
		return s.State == stateNotFound
	})

	// A's job still completes normally. B must never receive a progress or
	// terminal frame for job-A; its own not_found replies are fine.
	close(fr.runBlock)
	final := ca.waitTerminal("job-A")
	if final.State != stateComplete {
		t.Fatalf("A's job should complete, got %+v", final)
	}
	for _, s := range cb.stop() {
		if s.ID == "job-A" && (s.State == stateRunning || s.State == stateComplete ||
			s.State == stateFailed || s.State == stateCancelled) {
			t.Fatalf("B received a real event for A's job: %+v", s)
		}
	}
	ca.stop()
}

// TestDisconnectCancelsQueuedJob: dropping the connection while queued removes
// the job and frees the queue; it never runs.
func TestDisconnectCancelsQueuedJob(t *testing.T) {
	d, srv, runners := testDaemon(t)
	a := dialWS(t, srv)

	sendMsg(t, a, withID(encodeMsg("client-A", "in1.mp4", "out1.mp4"), "job-1"))
	first := runnerAt(t, runners, 0)
	<-first.probeStarted

	sendMsg(t, a, withID(encodeMsg("client-A", "in2.mp4", "out2.mp4"), "job-2"))
	waitFor(t, "job-2 queued", func() bool { return d.queue.size() == 1 })

	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "queued job cleaned on disconnect", func() bool { return d.queue.size() == 0 })
	waitFor(t, "first job cancelled on disconnect", first.isCancelled)
}

// TestDisconnectStopsRunningJob: a dropped connection stops the live encode.
func TestDisconnectStopsRunningJob(t *testing.T) {
	d, srv, runners := testDaemon(t)
	a := dialWS(t, srv)

	sendMsg(t, a, withID(encodeMsg("client-A", "in.mp4", "out.mp4"), "job-1"))
	fr := runnerAt(t, runners, 0)
	<-fr.probeStarted
	close(fr.probeBlock)
	<-fr.runStarted

	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "running job stopped on disconnect", fr.isCancelled)
	waitFor(t, "job marked terminal", func() bool {
		j, ok := d.store.get("job-1")
		return ok && j.isTerminal()
	})
	j, _ := d.store.get("job-1")
	if snap := j.snapshot(); snap.State != stateCancelled {
		t.Fatalf("want cancelled after disconnect, got %+v", snap)
	}
}

// TestReconnectBeforeDisconnectRebindsRunningJob: a second connection using the
// same clientID takes over while the first is still open, so the job keeps
// running and its progress/result flow to the new connection.
func TestReconnectBeforeDisconnectRebindsRunningJob(t *testing.T) {
	_, srv, runners := testDaemon(t)
	a := dialWS(t, srv)
	ca := newCollector(t, a)

	sendMsg(t, a, withID(encodeMsg("client-A", "in.mp4", "out.mp4"), "job-1"))
	fr := runnerAt(t, runners, 0)
	<-fr.probeStarted
	close(fr.probeBlock)
	<-fr.runStarted
	time.Sleep(30 * time.Millisecond) // let some progress frames flow

	// Reconnect with the same clientID while a is still open: this rebinds the
	// client and must not cancel the job.
	a2 := dialWS(t, srv)
	c2 := newCollector(t, a2)
	sendMsg(t, a2, Message{Type: "query", ClientID: "client-A", ID: "job-1"})
	c2.waitForStatus("running snapshot after rebind", func(s Status) bool {
		return s.ID == "job-1" && s.State == stateRunning
	})

	// Closing the old connection now must not cancel a job the live a2
	// connection still owns.
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	if fr.isCancelled() {
		t.Fatal("job cancelled when a still-live rebind existed")
	}

	close(fr.runBlock)
	final := c2.waitTerminal("job-1")
	if final.State != stateComplete {
		t.Fatalf("want completion on rebound connection, got %+v", final)
	}
	var sawProgress bool
	for _, s := range c2.stop() {
		if s.State == stateRunning {
			sawProgress = true
		}
	}
	if !sawProgress {
		t.Fatal("rebound connection never received progress")
	}
	ca.stop()
}

// TestReconnectAfterDisconnectReportsCancelled: a job stopped because its
// connection dropped answers a later reconnect query with a definite
// cancelled state, never the wrong job's result.
func TestReconnectAfterDisconnectReportsCancelled(t *testing.T) {
	d, srv, runners := testDaemon(t)
	a := dialWS(t, srv)

	sendMsg(t, a, withID(encodeMsg("client-A", "in.mp4", "out.mp4"), "job-1"))
	fr := runnerAt(t, runners, 0)
	<-fr.probeStarted
	close(fr.probeBlock)
	<-fr.runStarted

	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "job cancelled after disconnect", fr.isCancelled)
	waitFor(t, "cancelled terminal stored", func() bool {
		j, ok := d.store.get("job-1")
		return ok && j.isTerminal()
	})

	a2 := dialWS(t, srv)
	c2 := newCollector(t, a2)
	sendMsg(t, a2, Message{Type: "query", ClientID: "client-A", ID: "job-1"})
	snap := c2.waitForStatus("cancelled snapshot", func(s Status) bool {
		return s.ID == "job-1" && s.State == stateCancelled
	})
	if !snap.Cancelled {
		t.Fatalf("want cancelled flag set, got %+v", snap)
	}
	// Repeated queries return the same stored terminal result.
	sendMsg(t, a2, Message{Type: "query", ClientID: "client-A", ID: "job-1"})
	again := c2.waitForStatus("second cancelled snapshot", func(s Status) bool {
		return s.ID == "job-1" && s.State == stateCancelled
	})
	if again.State != stateCancelled {
		t.Fatalf("second query changed result: %+v", again)
	}
	c2.stop()
}

// TestReconnectListsAllJobs: an ID-less query lists every job the client owns
// with its current state, and none belonging to another client.
func TestReconnectListsAllJobs(t *testing.T) {
	_, srv, runners := testDaemon(t)
	a := dialWS(t, srv)
	ca := newCollector(t, a)

	sendMsg(t, a, withID(encodeMsg("client-A", "in.mp4", "done.mp4"), "job-done"))
	fr := runnerAt(t, runners, 0)
	<-fr.probeStarted
	close(fr.probeBlock)
	<-fr.runStarted
	close(fr.runBlock)
	ca.waitTerminal("job-done")
	ca.stop()

	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	a2 := dialWS(t, srv)
	sendMsg(t, a2, Message{Type: "query", ClientID: "client-A"})
	raw := readRaw(t, a2)
	if raw["type"] != "jobs" {
		t.Fatalf("want a jobs listing, got %+v", raw)
	}
	list, ok := raw["jobs"].([]any)
	if !ok || len(list) != 1 {
		t.Fatalf("want exactly one owned job, got %+v", raw["jobs"])
	}
	first := list[0].(map[string]any)
	if first["id"] != "job-done" || first["state"] != stateComplete {
		t.Fatalf("want stored completion, got %+v", first)
	}
}

// TestQueryUnknownJob: cleaned-up or never-existing IDs get a definite answer.
func TestQueryUnknownJob(t *testing.T) {
	_, srv, _ := testDaemon(t)
	a := dialWS(t, srv)
	c := newCollector(t, a)

	sendMsg(t, a, Message{Type: "query", ClientID: "client-A", ID: "ghost"})
	s := c.waitForStatus("not_found for ghost", func(s Status) bool {
		return s.ID == "ghost" && s.State == stateNotFound
	})
	_ = s

	// Another client's job is also not visible.
	sendMsg(t, a, Message{Type: "query", ClientID: "client-X", ID: "job-1"})
	c.waitForStatus("not_found cross-client", func(s Status) bool {
		return s.ID == "job-1" && s.State == stateNotFound
	})
	c.stop()
}

// TestQueueFullRejectsOnlyNewJobs: a full queue rejects the newcomer while
// queued and running jobs keep working.
func TestQueueFullRejectsOnlyNewJobs(t *testing.T) {
	d, srv, runners := testDaemon(t)
	a := dialWS(t, srv)
	c := newCollector(t, a)

	// Fill the queue: one running plus maxQueuedJobs queued.
	sendMsg(t, a, withID(encodeMsg("client-A", "in0.mp4", "out0.mp4"), "job-0"))
	first := runnerAt(t, runners, 0)
	<-first.probeStarted

	for i := 1; i <= maxQueuedJobs; i++ {
		id := "job-" + itoa(i)
		sendMsg(t, a, withID(encodeMsg("client-A", "in.mp4", "o.mp4"), id))
	}
	waitFor(t, "queue to fill", func() bool { return d.queue.size() == maxQueuedJobs })

	sendMsg(t, a, withID(encodeMsg("client-A", "in.mp4", "overflow.mp4"), "job-overflow"))
	rejected := c.waitForStatus("overflow rejected", func(s Status) bool {
		return s.ID == "job-overflow" && s.State == stateFailed
	})
	if rejected.Err == "" {
		t.Fatalf("rejection should carry an error, got %+v", rejected)
	}
	if d.queue.size() != maxQueuedJobs {
		t.Fatalf("rejected job must not take a queue slot, size=%d", d.queue.size())
	}
	if _, ok := d.store.get("job-overflow"); !ok {
		t.Fatal("rejected job should still be recorded with its terminal state")
	}

	// Existing jobs proceed once the worker frees up.
	close(first.probeBlock)
	<-first.runStarted
	close(first.runBlock)
	waitFor(t, "next queued job to start", func() bool { return runners.count() >= 2 })
	c.stop()
}

// TestTerminalEmittedOnceAndNoProgressAfter: a job ends with exactly one
// terminal frame and nothing follows it.
func TestTerminalEmittedOnceAndNoProgressAfter(t *testing.T) {
	_, srv, runners := testDaemon(t)
	a := dialWS(t, srv)
	c := newCollector(t, a)

	sendMsg(t, a, withID(encodeMsg("client-A", "in.mp4", "out.mp4"), "job-1"))
	fr := runnerAt(t, runners, 0)
	<-fr.probeStarted
	close(fr.probeBlock)
	<-fr.runStarted
	time.Sleep(40 * time.Millisecond) // progress frames
	close(fr.runBlock)

	c.waitTerminal("job-1")
	// Settle past any stray late frame, then inspect the full sequence.
	time.Sleep(60 * time.Millisecond)
	msgs := c.stop()

	terminal := 0
	terminalIdx := -1
	for i, s := range msgs {
		if s.State == stateComplete || s.State == stateFailed || s.State == stateCancelled {
			terminal++
			terminalIdx = i
		}
	}
	if terminal != 1 {
		t.Fatalf("want exactly 1 terminal frame, got %d: %+v", terminal, msgs)
	}
	if terminalIdx != len(msgs)-1 {
		t.Fatalf("terminal frame at %d is not the last frame (%d total)", terminalIdx, len(msgs))
	}
}

// TestTwoPassTempDirCleanedOnCancel: cancelling a two-pass encode removes its
// temp log directory rather than leaving files behind.
func TestTwoPassTempDirCleanedOnCancel(t *testing.T) {
	_, srv, runners := testDaemon(t)
	a := dialWS(t, srv)
	c := newCollector(t, a)

	twoPass := encodeMsg("client-A", "in.mp4", "out.mp4")
	twoPass.Payload = `{"video":{"codec":"libx264","pass":"2","bitrate":"2M"}}`
	sendMsg(t, a, withID(twoPass, "job-1"))

	fr := runnerAt(t, runners, 0)
	<-fr.probeStarted
	close(fr.probeBlock)
	<-fr.runStarted

	sendMsg(t, a, Message{Type: "cancel", ClientID: "client-A", ID: "job-1"})
	c.waitTerminal("job-1")
	c.stop()

	// The Encode's Close() runs via defer in runJob; verify no ffmpegd temp
	// directories are left in the OS temp root.
	entries, _ := os.ReadDir(os.TempDir())
	for _, e := range entries {
		if hasPrefix(e.Name(), "ffmpegd-2pass-") {
			t.Fatalf("temp two-pass dir left behind: %s", e.Name())
		}
	}
}

// TestLegacyClientWithoutIDsStillWorks: the original single-connection flow
// (no clientId, no job id, bare cancel) keeps functioning.
func TestLegacyClientWithoutIDsStillWorks(t *testing.T) {
	_, srv, runners := testDaemon(t)
	a := dialWS(t, srv)
	c := newCollector(t, a)

	// No clientId, no id: server assigns both.
	sendMsg(t, a, Message{Type: "encode", Input: "in.mp4", Output: "out.mp4", Payload: `{}`})
	fr := runnerAt(t, runners, 0)
	<-fr.probeStarted
	close(fr.probeBlock)
	<-fr.runStarted

	// Bare cancel targets this connection's own active job.
	sendMsg(t, a, Message{Type: "cancel"})
	waitFor(t, "legacy bare cancel", fr.isCancelled)
	c.waitForStatus("legacy cancellation frame", func(s Status) bool {
		return s.Cancelled && s.State == stateCancelled
	})
	c.stop()
}

// TestFilesEndpointStillServed: the /files contract is unchanged.
func TestFilesEndpointStillServed(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/files", handleFiles)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := srv.Client().Get(srv.URL + "/files?prefix=.")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status=%d", resp.StatusCode)
	}
}

func withID(m Message, id string) Message {
	m.ID = id
	return m
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}
