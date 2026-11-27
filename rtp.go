package main

import (
	"errors"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v3"
)

const (
	// rtpFailureThreshold is the number of consecutive read or write failures
	// after which the listener shuts itself down in an orderly way instead of
	// spinning (reads) or silently dropping packets (writes) forever.
	rtpFailureThreshold = 16
	// rtpErrorBackoff caps the tight loop a broken UDP socket would otherwise
	// cause and leaves room for transient errors to recover.
	rtpErrorBackoff = 10 * time.Millisecond
)

// rtpTrackWriter is the TrackLocalStaticRTP surface the listener depends on.
// Declaring it as an interface makes the write-failure path testable.
type rtpTrackWriter interface {
	Write([]byte) (int, error)
}

// rtpListener owns one UDP socket that feeds one RTP track. It can be stopped
// explicitly (service shutdown, media disabled) or stop itself after repeated
// I/O failures; either way the socket is closed and the port is released so a
// new listener can bind it again.
type rtpListener struct {
	ip        string
	port      int
	mediaType string
	track     rtpTrackWriter

	mu      sync.Mutex
	conn    *net.UDPConn
	stopCh  chan struct{}
	doneCh  chan struct{}
	running bool

	// Observable failure counters. Consecutive failures trigger a shutdown; a
	// successful read/write resets the corresponding streak.
	readFailures  atomic.Int64
	writeFailures atomic.Int64
}

func newRtpListener(ip string, port int, mediaType string, track rtpTrackWriter) *rtpListener {
	return &rtpListener{
		ip:        ip,
		port:      port,
		mediaType: mediaType,
		track:     track,
	}
}

// listenRtp keeps the original entry point: bind and start serving in the
// background. A binding failure is fatal for the process, matching the
// previous behaviour of panicking in the listener goroutine.
func listenRtp(ip string, port int, mediaType string, track *webrtc.TrackLocalStaticRTP) *rtpListener {
	listener := newRtpListener(ip, port, mediaType, track)
	if err := listener.Start(); err != nil {
		log.Panicln(err)
	}
	return listener
}

// Start binds the UDP port and launches the read loop. It returns an error if
// the port cannot be bound. A stopped listener may be started again, which
// rebinds the same address.
func (l *rtpListener) Start() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.running {
		return nil
	}

	conn, err := net.ListenUDP("udp", &net.UDPAddr{
		IP:   net.ParseIP(l.ip),
		Port: l.port,
	})
	if err != nil {
		return err
	}

	l.conn = conn
	l.stopCh = make(chan struct{})
	l.doneCh = make(chan struct{})
	l.running = true
	l.readFailures.Store(0)
	l.writeFailures.Store(0)

	log.Printf("Listening for UDP RTP packets (%s) on %s:%d", l.mediaType, l.ip, l.port)

	go l.readLoop()
	return nil
}

// Stop closes the UDP socket (releasing the port) and waits until the read
// loop has exited. It is safe to call multiple times and on an already
// stopped listener. It never closes anything owned by another listener.
func (l *rtpListener) Stop() {
	l.mu.Lock()
	if !l.running {
		l.mu.Unlock()
		return
	}
	conn := l.conn
	stopCh := l.stopCh
	doneCh := l.doneCh
	l.running = false
	l.mu.Unlock()

	close(stopCh)
	// Unblock ReadFrom so the loop can exit promptly.
	_ = conn.Close()
	<-doneCh
}

func (l *rtpListener) readLoop() {
	// Own the socket for the lifetime of this loop. Restarting the listener
	// while this loop is winding down installs a new conn; the deferred
	// cleanup must only touch the socket this loop actually read from.
	l.mu.Lock()
	conn := l.conn
	l.mu.Unlock()

	defer func() {
		l.mu.Lock()
		l.running = false
		if l.conn == conn {
			// Closing here is harmless after Stop() and essential when the
			// loop exits on its own because of repeated failures.
			_ = conn.Close()
			l.conn = nil
		}
		doneCh := l.doneCh
		l.mu.Unlock()
		close(doneCh)
	}()

	buf := make([]byte, 1500)

	for {
		n, _, err := conn.ReadFrom(buf)
		if err != nil {
			// Explicit shutdown: leave quietly.
			if l.stopping() {
				return
			}

			failures := l.readFailures.Add(1)
			log.Printf("RTP UDP read error (%s), consecutive failures: %d, error: %v", l.mediaType, failures, err)
			if failures >= rtpFailureThreshold {
				log.Printf("RTP listener (%s) giving up after %d consecutive read failures; releasing UDP port %d", l.mediaType, failures, l.port)
				return
			}
			if !l.wait(rtpErrorBackoff) {
				return
			}
			continue
		}
		l.readFailures.Store(0)

		if _, err := l.track.Write(buf[:n]); err != nil {
			failures := l.writeFailures.Add(1)
			log.Printf("RTP track write error (%s), consecutive failures: %d, error: %v", l.mediaType, failures, err)
			if failures >= rtpFailureThreshold {
				log.Printf("RTP listener (%s) giving up after %d consecutive write failures; releasing UDP port %d", l.mediaType, failures, l.port)
				return
			}
			continue
		}
		l.writeFailures.Store(0)
	}
}

// wait sleeps for d but returns early when the listener is stopped. The bool
// result reports whether the full delay elapsed.
func (l *rtpListener) wait(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()

	l.mu.Lock()
	stopCh := l.stopCh
	l.mu.Unlock()

	select {
	case <-stopCh:
		return false
	case <-timer.C:
		return true
	}
}

func (l *rtpListener) stopping() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.running
}

// Done returns a channel closed once the read loop has exited and the socket
// has been released. It is replaced on every successful Start.
func (l *rtpListener) Done() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.doneCh
}

// Running reports whether the listener currently holds the UDP port.
func (l *rtpListener) Running() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.running
}

// Addr returns the bound local address, or nil when the listener is stopped.
func (l *rtpListener) Addr() net.Addr {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn == nil {
		return nil
	}
	return l.conn.LocalAddr()
}

// ReadFailureCount and WriteFailureCount expose the accumulated failure
// streaks for observability.
func (l *rtpListener) ReadFailureCount() int64  { return l.readFailures.Load() }
func (l *rtpListener) WriteFailureCount() int64 { return l.writeFailures.Load() }

// errClosedRtpSink is a stand-in for a permanently broken write track.
var errClosedRtpSink = errors.New("rtp track write failed: sink closed")
