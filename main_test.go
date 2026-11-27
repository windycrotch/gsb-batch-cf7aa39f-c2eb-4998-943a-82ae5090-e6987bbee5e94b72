package main

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/pion/webrtc/v3"
)

// waitForUDPPortHeld blocks until a second socket can no longer bind the port,
// i.e. the service's listener has taken it.
func waitForUDPPortHeld(t *testing.T, port int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: port})
		if err != nil {
			return // port is held
		}
		_ = conn.Close()
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("UDP port %d was never bound by the service", port)
}

// waitForUDPPortFree blocks until a fresh socket can bind the port.
func waitForUDPPortFree(t *testing.T, port int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: port})
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("UDP port %d was not released", port)
}

func waitForTCPReady(t *testing.T, port string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", "127.0.0.1:"+port, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("HTTP server on port %s never became ready", port)
}

func waitForTCPPortFree(t *testing.T, port string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", "127.0.0.1:"+port, 100*time.Millisecond)
		if err != nil {
			return
		}
		_ = conn.Close()
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("TCP port %s was not released", port)
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen tcp: %v", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	return port
}

func testConfig(t *testing.T) ConfigStruct {
	t.Helper()
	return ConfigStruct{
		ServeIp:        "127.0.0.1",
		ServePort:      strconv.Itoa(freeTCPPort(t)),
		RtpHost:        "127.0.0.1",
		EnableVideo:    true,
		EnableAudio:    false,
		RtpVideoPort:   freeUDPPort(t),
		VideoTrackName: "default",
		VideoCodec:     "video/VP8",
		ApiLocation:    "/rtp2webrtc/api/v1/offer",
	}
}

// TestRunLifecycle exercises the whole service: it answers a real HTTP offer,
// keeps the session alive, releases every port on shutdown and can rebind them
// on a second run.
func TestRunLifecycle(t *testing.T) {
	prevConfig := config
	defer func() { config = prevConfig }()
	peerSessions.closeAll()
	defer peerSessions.closeAll()

	config = testConfig(t)
	rtpPort := config.RtpVideoPort
	servePort := config.ServePort
	endpoint := "http://127.0.0.1:" + servePort + config.ApiLocation

	startAndAnswer := func() {
		ctx, cancel := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() { runDone <- run(ctx) }()

		waitForTCPReady(t, servePort)
		waitForUDPPortHeld(t, rtpPort)

		clientPC, offer := newClientOffer(t)
		defer clientPC.Close()
		answer := postOffer(t, endpoint, offer)
		if answer.Type != webrtc.SDPTypeAnswer {
			t.Fatalf("type = %q, want answer", answer.Type)
		}
		if err := clientPC.SetRemoteDescription(answer); err != nil {
			t.Fatalf("apply answer: %v", err)
		}
		if peerSessions.len() != 1 {
			t.Fatalf("want 1 live session, got %d", peerSessions.len())
		}

		cancel()
		select {
		case err := <-runDone:
			if err != nil {
				t.Fatalf("run returned error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("run did not return after shutdown")
		}

		waitForUDPPortFree(t, rtpPort)
		waitForTCPPortFree(t, servePort)
		if peerSessions.len() != 0 {
			t.Fatalf("all sessions must be closed after shutdown, got %d", peerSessions.len())
		}
	}

	startAndAnswer()
	// Same ports, same configuration: a new run must bind everything again.
	startAndAnswer()
}
