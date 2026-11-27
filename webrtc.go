package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"sync"

	"github.com/pion/webrtc/v3"
)

// errSessionAbandoned is returned when a peer connection is closed before its
// answer could be sent, typically because the HTTP client gave up.
var errSessionAbandoned = errors.New("peer connection closed before the answer was produced")

// peerSession ties a single HTTP request to its own PeerConnection. Every
// request gets its own instance, so tearing one session down can never affect
// the sessions of other viewers.
type peerSession struct {
	pc *webrtc.PeerConnection

	// closed is closed by close() exactly once.
	closed chan struct{}
	once   sync.Once
	err    error
}

func newPeerSession() (*peerSession, error) {
	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{
		ICEServers: []webrtc.ICEServer{
			{
				URLs: iceServersArray,
			},
		},
	})
	if err != nil {
		return nil, err
	}

	session := &peerSession{
		pc:     pc,
		closed: make(chan struct{}),
	}

	if config.EnableVideo {
		if _, err := pc.AddTrack(videoTrack); err != nil {
			_ = pc.Close()
			return nil, err
		}
	}

	if config.EnableAudio {
		if _, err := pc.AddTrack(audioTrack); err != nil {
			_ = pc.Close()
			return nil, err
		}
	}

	// The callback closes only this session's own PeerConnection. It captures
	// the session pointer, never any shared/global connection, so a late state
	// notification from an old, replaced session cannot touch a new one.
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		log.Printf("Connection state changed: %s", state)
		switch state {
		case webrtc.PeerConnectionStateDisconnected:
			fallthrough
		case webrtc.PeerConnectionStateFailed:
			log.Println("Explicitly closing connection")
			session.close()
		}
	})

	peerSessions.add(session)
	return session, nil
}

// close shuts down this session's PeerConnection. It is idempotent and safe to
// call concurrently from the state-change callback, the request-abort watcher
// and shutdown code. Only this session's own connection is affected.
func (s *peerSession) close() {
	s.once.Do(func() {
		s.err = s.pc.Close()
		peerSessions.remove(s)
		close(s.closed)
	})
}

// watchRequest closes this session if the HTTP request that owns it is
// abandoned before the answer has been sent. Once responseSent is closed (or
// the session is already gone) it leaves connection lifetime management to the
// ICE/DTLS state-change callback.
func (s *peerSession) watchRequest(ctx context.Context, responseSent <-chan struct{}) {
	select {
	case <-ctx.Done():
		log.Println("Client abandoned the request; closing its peer connection")
		s.close()
	case <-responseSent:
	case <-s.closed:
	}
}

// sessionRegistry tracks every live peer session so they can all be closed on
// shutdown and so tests can observe lifecycle state.
type sessionRegistry struct {
	mu       sync.Mutex
	sessions map[*peerSession]struct{}
}

func newSessionRegistry() *sessionRegistry {
	return &sessionRegistry{sessions: make(map[*peerSession]struct{})}
}

func (r *sessionRegistry) add(session *peerSession) {
	r.mu.Lock()
	r.sessions[session] = struct{}{}
	r.mu.Unlock()
}

func (r *sessionRegistry) remove(session *peerSession) {
	r.mu.Lock()
	delete(r.sessions, session)
	r.mu.Unlock()
}

func (r *sessionRegistry) snapshot() []*peerSession {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]*peerSession, 0, len(r.sessions))
	for session := range r.sessions {
		result = append(result, session)
	}
	return result
}

func (r *sessionRegistry) len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.sessions)
}

func (r *sessionRegistry) closeAll() {
	for _, session := range r.snapshot() {
		session.close()
	}
}

var peerSessions = newSessionRegistry()

func initWebrtcTrack(mediaType string, codec string, trackName string) *webrtc.TrackLocalStaticRTP {
	track, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: codec}, mediaType, trackName)

	if err != nil {
		log.Panicln(err)
	}

	return track
}

// negotiateSession builds an answer for the supplied offer using a brand new,
// request-private PeerConnection. The offer is a local value owned by this
// call: concurrent requests can never overwrite each other's offers, and the
// returned answer always corresponds to the offer passed in here.
func negotiateSession(offer webrtc.SessionDescription) (*peerSession, *webrtc.SessionDescription, error) {
	session, err := newPeerSession()
	if err != nil {
		return nil, nil, err
	}

	if err := session.pc.SetRemoteDescription(offer); err != nil {
		session.close()
		return nil, nil, err
	}

	answer, err := session.pc.CreateAnswer(nil)
	if err != nil {
		session.close()
		return nil, nil, err
	}

	gatherComplete := webrtc.GatheringCompletePromise(session.pc)

	if err = session.pc.SetLocalDescription(answer); err != nil {
		session.close()
		return nil, nil, err
	}

	// GatheringCompletePromise is never resolved by PeerConnection.Close(), so
	// race it against the session being closed (e.g. the client aborts mid
	// handshake) to avoid waiting forever.
	select {
	case <-gatherComplete:
	case <-session.closed:
		return nil, nil, errSessionAbandoned
	}

	return session, session.pc.LocalDescription(), nil
}

func OnConnect(w http.ResponseWriter, r *http.Request) {
	if config.AllowCrossOrigin {
		header := w.Header()
		header.Add("Access-Control-Allow-Origin", "*")
		header.Add("Access-Control-Allow-Methods", "DELETE, POST, GET, OPTIONS")
		header.Add("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Requested-With")
		header.Add("Access-Control-Allow-Private-Network", "Content-Type, Authorization, X-Requested-With")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}
	}

	if r.Method != "POST" {
		log.Println("Invalid HTTP method!")
		http.Error(w, "Invalid HTTP method", http.StatusBadRequest)
		return
	}

	// Request-local variable on purpose. Decoding into a package-level
	// variable lets concurrent requests clobber each other's offers, producing
	// answers that do not match the requester.
	var offer webrtc.SessionDescription
	if err := json.NewDecoder(r.Body).Decode(&offer); err != nil {
		http.Error(w, "Bad session description", http.StatusBadRequest)
		return
	}

	session, answer, err := negotiateSession(offer)
	if err != nil {
		if errors.Is(err, errSessionAbandoned) {
			log.Println("Offer request abandoned before its answer was ready; nothing to send")
			return
		}
		log.Printf("Failed to negotiate WebRTC session: %v", err)
		http.Error(w, "Failed to negotiate session", http.StatusInternalServerError)
		return
	}

	// If the client disconnects while the response is being produced, close
	// only this request's connection. The watcher disarms itself as soon as the
	// response has been written.
	responseSent := make(chan struct{})
	go session.watchRequest(r.Context(), responseSent)

	response, err := json.Marshal(answer)
	if err != nil {
		close(responseSent)
		log.Printf("Failed to encode session description: %v", err)
		http.Error(w, "Failed to encode session description", http.StatusInternalServerError)
		session.close()
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if _, err := w.Write(response); err != nil {
		close(responseSent)
		log.Printf("Failed to send session description: %v", err)
		session.close()
		return
	}
	close(responseSent)
}
