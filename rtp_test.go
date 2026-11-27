package main

import (
	"net"
	"testing"
	"time"
)

// fakeRtpSink stands in for *webrtc.TrackLocalStaticRTP in listener tests.
type fakeRtpSink struct {
	packets chan []byte
	fail    bool
	writes  int
}

func newFakeRtpSink() *fakeRtpSink {
	return &fakeRtpSink{packets: make(chan []byte, 32)}
}

func (f *fakeRtpSink) Write(p []byte) (int, error) {
	f.writes++
	if f.fail {
		return 0, errClosedRtpSink
	}
	cp := append([]byte(nil), p...)
	select {
	case f.packets <- cp:
	default:
	}
	return len(p), nil
}

// freeUDPPort asks the OS for a currently free port.
func freeUDPPort(t *testing.T) int {
	t.Helper()
	addr, err := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ResolveUDPAddr: %v", err)
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		t.Fatalf("ListenUDP: %v", err)
	}
	port := conn.LocalAddr().(*net.UDPAddr).Port
	_ = conn.Close()
	return port
}

func dialUDP(t *testing.T, port int) *net.UDPConn {
	t.Helper()
	conn, err := net.DialUDP("udp", nil, &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: port})
	if err != nil {
		t.Fatalf("DialUDP: %v", err)
	}
	return conn
}

func waitDone(t *testing.T, ch <-chan struct{}, timeout time.Duration, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("timed out waiting: %s", msg)
	}
}

func TestRtpListenerForwardsPackets(t *testing.T) {
	port := freeUDPPort(t)
	sink := newFakeRtpSink()
	listener := newRtpListener("127.0.0.1", port, "video", sink)
	if err := listener.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer listener.Stop()

	if !listener.Running() {
		t.Fatal("listener should be running after Start")
	}

	sender := dialUDP(t, port)
	defer sender.Close()

	payload := []byte{0x80, 0x60, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a}
	for i := 0; i < 3; i++ {
		if _, err := sender.Write(payload); err != nil {
			t.Fatalf("write UDP: %v", err)
		}
	}

	select {
	case got := <-sink.packets:
		if string(got) != string(payload) {
			t.Fatalf("forwarded packet mismatch: got %v want %v", got, payload)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("listener did not forward RTP packet to the track")
	}

	if listener.ReadFailureCount() != 0 || listener.WriteFailureCount() != 0 {
		t.Fatalf("no failures expected, got read=%d write=%d", listener.ReadFailureCount(), listener.WriteFailureCount())
	}
}

func TestRtpListenerStopsAfterPersistentWriteFailures(t *testing.T) {
	port := freeUDPPort(t)
	sink := newFakeRtpSink()
	sink.fail = true
	listener := newRtpListener("127.0.0.1", port, "audio", sink)
	if err := listener.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	sender := dialUDP(t, port)
	defer sender.Close()

	for i := 0; i < rtpFailureThreshold+2; i++ {
		if _, err := sender.Write([]byte("rtp-packet")); err != nil {
			t.Fatalf("write UDP: %v", err)
		}
	}

	waitDone(t, listener.Done(), 3*time.Second, "listener exit after write failures")

	if listener.Running() {
		t.Fatal("listener should have stopped itself")
	}
	if listener.WriteFailureCount() < rtpFailureThreshold {
		t.Fatalf("write failure count = %d, want >= %d", listener.WriteFailureCount(), rtpFailureThreshold)
	}

	// The port must have been released: another socket can bind it, and the
	// listener itself can rebind it.
	probe, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: port})
	if err != nil {
		t.Fatalf("port not released after write-failure shutdown: %v", err)
	}
	_ = probe.Close()

	if err := listener.Start(); err != nil {
		t.Fatalf("restart after write-failure shutdown: %v", err)
	}
	defer listener.Stop()
	if !listener.Running() {
		t.Fatal("listener should be running again after restart")
	}
}

func TestRtpListenerStopsAfterPersistentReadFailures(t *testing.T) {
	port := freeUDPPort(t)
	sink := newFakeRtpSink()
	listener := newRtpListener("127.0.0.1", port, "video", sink)
	if err := listener.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Pull the socket out from under the read loop. Every subsequent ReadFrom
	// errors until the failure threshold is reached.
	listener.mu.Lock()
	conn := listener.conn
	listener.mu.Unlock()
	_ = conn.Close()

	waitDone(t, listener.Done(), 5*time.Second, "listener exit after read failures")

	if listener.Running() {
		t.Fatal("listener should have stopped after repeated read errors")
	}
	if listener.ReadFailureCount() < rtpFailureThreshold {
		t.Fatalf("read failure count = %d, want >= %d", listener.ReadFailureCount(), rtpFailureThreshold)
	}

	// Rebind the same port after the orderly exit.
	if err := listener.Start(); err != nil {
		t.Fatalf("restart after read-failure shutdown: %v", err)
	}
	defer listener.Stop()
}

func TestRtpListenerStopReleasesPortAndRebinds(t *testing.T) {
	port := freeUDPPort(t)
	sink := newFakeRtpSink()
	listener := newRtpListener("127.0.0.1", port, "video", sink)
	if err := listener.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	listener.Stop()
	waitDone(t, listener.Done(), 2*time.Second, "listener exit after Stop")

	if listener.Running() {
		t.Fatal("listener should not be running after Stop")
	}
	if listener.Addr() != nil {
		t.Fatal("listener should hold no address after Stop")
	}

	// Repeated Stop must be harmless.
	listener.Stop()

	// Port released: a fresh socket can take it.
	probe, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: port})
	if err != nil {
		t.Fatalf("port still occupied after Stop: %v", err)
	}
	_ = probe.Close()

	// And the same listener can rebind.
	if err := listener.Start(); err != nil {
		t.Fatalf("restart: %v", err)
	}
	if err := listener.Start(); err != nil {
		t.Fatalf("second Start should be a no-op: %v", err)
	}
	defer listener.Stop()

	addr := listener.Addr()
	if addr == nil || addr.(*net.UDPAddr).Port != port {
		t.Fatalf("rebound address = %v, want port %d", addr, port)
	}
}

func TestRtpListenerDoesNotHoldPortBeforeStart(t *testing.T) {
	port := freeUDPPort(t)
	listener := newRtpListener("127.0.0.1", port, "video", newFakeRtpSink())
	if listener.Running() {
		t.Fatal("listener must not be running before Start")
	}
	if listener.Done() != nil {
		t.Fatal("Done channel should only exist once started")
	}
}

// TestRtpListenerRestartCycles rebinds the same port repeatedly and verifies
// the new socket of each generation is never torn down by the previous
// generation's read-loop cleanup.
func TestRtpListenerRestartCycles(t *testing.T) {
	port := freeUDPPort(t)
	sink := newFakeRtpSink()
	listener := newRtpListener("127.0.0.1", port, "video", sink)

	for cycle := 0; cycle < 5; cycle++ {
		if err := listener.Start(); err != nil {
			t.Fatalf("cycle %d Start: %v", cycle, err)
		}
		if !listener.Running() {
			t.Fatalf("cycle %d: not running", cycle)
		}

		sender := dialUDP(t, port)
		payload := []byte{0x80, 0x60, byte(cycle), 0x02}
		if _, err := sender.Write(payload); err != nil {
			t.Fatalf("cycle %d write UDP: %v", cycle, err)
		}
		select {
		case got := <-sink.packets:
			if got[2] != byte(cycle) {
				t.Fatalf("cycle %d: stale packet from an older socket generation", cycle)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("cycle %d: new socket did not deliver packets", cycle)
		}
		sender.Close()

		listener.Stop()
		waitDone(t, listener.Done(), 2*time.Second, "stop in restart cycle")
	}
}
