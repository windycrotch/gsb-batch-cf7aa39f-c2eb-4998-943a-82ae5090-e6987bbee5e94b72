package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/pion/webrtc/v3"
)

// withNoTracks runs a test with video/audio tracks disabled so the global
// tracks are not needed.
func withNoTracks(t *testing.T) func() {
	t.Helper()
	prevVideo, prevAudio := config.EnableVideo, config.EnableAudio
	config.EnableVideo, config.EnableAudio = false, false
	return func() {
		config.EnableVideo, config.EnableAudio = prevVideo, prevAudio
	}
}

func newClientOffer(t *testing.T) (*webrtc.PeerConnection, webrtc.SessionDescription) {
	t.Helper()
	pc, offer, err := newClientOfferErr()
	if err != nil {
		t.Fatalf("%v", err)
	}
	return pc, offer
}

func postOffer(t *testing.T, endpoint string, offer webrtc.SessionDescription) webrtc.SessionDescription {
	t.Helper()
	answer, err := postOfferErr(endpoint, offer)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return answer
}

// postOfferErr is the goroutine-safe variant: it returns an error instead of
// failing the test, so it can be used from spawned goroutines where t.Fatalf
// is not allowed.
func postOfferErr(endpoint string, offer webrtc.SessionDescription) (webrtc.SessionDescription, error) {
	body, err := json.Marshal(offer)
	if err != nil {
		return webrtc.SessionDescription{}, fmt.Errorf("marshal offer: %w", err)
	}
	resp, err := http.Post(endpoint, "application/json", bytes.NewReader(body))
	if err != nil {
		return webrtc.SessionDescription{}, fmt.Errorf("POST offer: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return webrtc.SessionDescription{}, fmt.Errorf("status = %d, want 200", resp.StatusCode)
	}
	var answer webrtc.SessionDescription
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		return webrtc.SessionDescription{}, fmt.Errorf("decode answer: %w", err)
	}
	return answer, nil
}

func newClientOfferErr() (*webrtc.PeerConnection, webrtc.SessionDescription, error) {
	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return nil, webrtc.SessionDescription{}, fmt.Errorf("NewPeerConnection: %w", err)
	}
	if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, webrtc.RTPTransceiverInit{
		Direction: webrtc.RTPTransceiverDirectionSendrecv,
	}); err != nil {
		_ = pc.Close()
		return nil, webrtc.SessionDescription{}, fmt.Errorf("AddTransceiverFromKind: %w", err)
	}
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		_ = pc.Close()
		return nil, webrtc.SessionDescription{}, fmt.Errorf("CreateOffer: %w", err)
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		_ = pc.Close()
		return nil, webrtc.SessionDescription{}, fmt.Errorf("SetLocalDescription: %w", err)
	}
	return pc, *pc.LocalDescription(), nil
}

func waitClosed(t *testing.T, session *peerSession) {
	t.Helper()
	select {
	case <-session.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("session did not close")
	}
}

// TestConcurrentOffersEachGetTheirOwnAnswer fires many offers at once. Every
// response must be a valid answer for the offer that request sent; with the
// old package-level offer variable, answers were swapped under concurrency and
// applying a foreign answer to a client PeerConnection fails.
func TestConcurrentOffersEachGetTheirOwnAnswer(t *testing.T) {
	restore := withNoTracks(t)
	defer restore()
	peerSessions.closeAll()
	defer peerSessions.closeAll()

	server := httptest.NewServer(http.HandlerFunc(OnConnect))
	defer server.Close()

	const viewers = 8
	var wg sync.WaitGroup
	errCh := make(chan error, viewers)
	wg.Add(viewers)

	start := make(chan struct{})
	for i := 0; i < viewers; i++ {
		go func() {
			defer wg.Done()
			clientPC, offer, err := newClientOfferErr()
			if err != nil {
				errCh <- err
				return
			}
			defer clientPC.Close()

			<-start // maximise the race window: all requests leave together
			answer, err := postOfferErr(server.URL, offer)
			if err != nil {
				errCh <- err
				return
			}

			if answer.Type != webrtc.SDPTypeAnswer {
				errCh <- fmt.Errorf("answer type %q, want answer", answer.Type)
				return
			}
			// A swapped answer carries a different ICE ufrag/pwd and DTLS
			// fingerprint; SetRemoteDescription rejects it.
			if err := clientPC.SetRemoteDescription(answer); err != nil {
				errCh <- fmt.Errorf("answer does not match this client's offer: %w", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Error(err)
	}

	if got := peerSessions.len(); got != viewers {
		t.Fatalf("live sessions = %d, want %d", got, viewers)
	}
}

// TestOnConnectRejectsInvalidRequests covers the unchanged error contract.
func TestOnConnectRejectsInvalidRequests(t *testing.T) {
	restore := withNoTracks(t)
	defer restore()
	peerSessions.closeAll()
	defer peerSessions.closeAll()

	server := httptest.NewServer(http.HandlerFunc(OnConnect))
	defer server.Close()

	resp, err := http.Post(server.URL, "application/json", bytes.NewReader([]byte("{not json")))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad JSON status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
	}
	resp.Body.Close()

	resp, err = http.Get(server.URL)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("GET status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
	}
	resp.Body.Close()

	if peerSessions.len() != 0 {
		t.Fatalf("failed requests must not leave sessions behind, got %d", peerSessions.len())
	}
}

// TestNegotiateSessionRejectsBadOfferAndCleansUp.
func TestNegotiateSessionRejectsBadOfferAndCleansUp(t *testing.T) {
	restore := withNoTracks(t)
	defer restore()
	peerSessions.closeAll()
	defer peerSessions.closeAll()

	_, _, err := negotiateSession(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: "garbage"})
	if err == nil {
		t.Fatal("expected error for malformed offer")
	}
	if peerSessions.len() != 0 {
		t.Fatalf("failed negotiation must not leak a session, got %d", peerSessions.len())
	}
}

// TestSessionCloseOnlyAffectsItsOwnConnection: closing one viewer's session
// must never touch another viewer's session, and close must be idempotent.
func TestSessionCloseOnlyAffectsItsOwnConnection(t *testing.T) {
	restore := withNoTracks(t)
	defer restore()
	peerSessions.closeAll()
	defer peerSessions.closeAll()

	clientA, offerA := newClientOffer(t)
	defer clientA.Close()
	sessionA, answerA, err := negotiateSession(offerA)
	if err != nil {
		t.Fatalf("negotiate A: %v", err)
	}
	if err := clientA.SetRemoteDescription(*answerA); err != nil {
		t.Fatalf("client A apply answer: %v", err)
	}

	clientB, offerB := newClientOffer(t)
	defer clientB.Close()
	sessionB, answerB, err := negotiateSession(offerB)
	if err != nil {
		t.Fatalf("negotiate B: %v", err)
	}
	if err := clientB.SetRemoteDescription(*answerB); err != nil {
		t.Fatalf("client B apply answer: %v", err)
	}

	if peerSessions.len() != 2 {
		t.Fatalf("want 2 live sessions, got %d", peerSessions.len())
	}

	// Late/duplicate state callback on the old session, then its teardown.
	sessionA.close()
	sessionA.close()
	waitClosed(t, sessionA)

	if peerSessions.len() != 1 {
		t.Fatalf("want exactly 1 live session after closing A, got %d", peerSessions.len())
	}
	select {
	case <-sessionB.closed:
		t.Fatal("session B must not be closed by session A's teardown")
	default:
	}
	// B is untouched: it stays in stable signaling state and its underlying
	// PeerConnection is not closed.
	if state := sessionB.pc.SignalingState(); state != webrtc.SignalingStateStable {
		t.Fatalf("session B signaling state = %v, want stable", state)
	}
	if state := sessionB.pc.ConnectionState(); state == webrtc.PeerConnectionStateClosed {
		t.Fatal("session B's PeerConnection was closed by session A's teardown")
	}

	// A brand-new session for the reconnecting browser must negotiate fine
	// even though the old session is gone.
	clientC, offerC := newClientOffer(t)
	defer clientC.Close()
	sessionC, answerC, err := negotiateSession(offerC)
	if err != nil {
		t.Fatalf("reconnect negotiation failed: %v", err)
	}
	defer sessionC.close()
	if err := clientC.SetRemoteDescription(*answerC); err != nil {
		t.Fatalf("reconnect answer rejected: %v", err)
	}
	if peerSessions.len() != 2 {
		t.Fatalf("want sessions B+C live (2), got %d", peerSessions.len())
	}
}

// TestWatchRequestLifecycle verifies that an abandoned request closes its own
// session and that a sent response disarms the watcher.
func TestWatchRequestLifecycle(t *testing.T) {
	restore := withNoTracks(t)
	defer restore()
	peerSessions.closeAll()
	defer peerSessions.closeAll()

	// Abandoned request: context cancellation closes the session.
	_, offer := newClientOffer(t)
	session, _, err := negotiateSession(offer)
	if err != nil {
		t.Fatalf("negotiate: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	responseSent := make(chan struct{})
	go session.watchRequest(ctx, responseSent)
	cancel()
	waitClosed(t, session)

	// Completed request: responseSent disarms the watcher, session stays open.
	_, offer2 := newClientOffer(t)
	session2, _, err := negotiateSession(offer2)
	if err != nil {
		t.Fatalf("negotiate: %v", err)
	}
	defer session2.close()
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	responseSent2 := make(chan struct{})
	go session2.watchRequest(ctx2, responseSent2)
	close(responseSent2)
	cancel2() // must not close anything now
	select {
	case <-session2.closed:
		t.Fatal("session must survive context cancellation after response sent")
	default:
	}
}

// TestRegistryCloseAllClosesEverySession.
func TestRegistryCloseAll(t *testing.T) {
	restore := withNoTracks(t)
	defer restore()
	peerSessions.closeAll()

	_, offerA := newClientOffer(t)
	sessionA, _, err := negotiateSession(offerA)
	if err != nil {
		t.Fatalf("negotiate A: %v", err)
	}
	_, offerB := newClientOffer(t)
	sessionB, _, err := negotiateSession(offerB)
	if err != nil {
		t.Fatalf("negotiate B: %v", err)
	}

	peerSessions.closeAll()
	waitClosed(t, sessionA)
	waitClosed(t, sessionB)
	if peerSessions.len() != 0 {
		t.Fatalf("registry should be empty, got %d", peerSessions.len())
	}
}

// TestOnConnectHappyPathAnswersAndKeepsSessionOpen proves the single-viewer
// flow still streams: an answer comes back as JSON and the session stays live.
func TestOnConnectHappyPath(t *testing.T) {
	restore := withNoTracks(t)
	defer restore()
	peerSessions.closeAll()
	defer peerSessions.closeAll()

	server := httptest.NewServer(http.HandlerFunc(OnConnect))
	defer server.Close()

	clientPC, offer := newClientOffer(t)
	defer clientPC.Close()

	answer := postOffer(t, server.URL, offer)
	if answer.Type != webrtc.SDPTypeAnswer {
		t.Fatalf("type = %q, want answer", answer.Type)
	}
	if err := clientPC.SetRemoteDescription(answer); err != nil {
		t.Fatalf("apply answer: %v", err)
	}
	if peerSessions.len() != 1 {
		t.Fatalf("session should remain open after answering, got %d", peerSessions.len())
	}
}
