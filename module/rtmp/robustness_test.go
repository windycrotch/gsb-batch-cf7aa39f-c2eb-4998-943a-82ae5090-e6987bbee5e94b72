package rtmp

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/im-pingo/liveforge/config"
	"github.com/im-pingo/liveforge/core"
)

// --- handshake hardening ---------------------------------------------------

func TestServerHandshakeRejectsUnsupportedVersion(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	errCh := make(chan error, 1)
	go func() { errCh <- ServerHandshakeWithTimeout(serverConn, time.Second) }()

	c0c1 := make([]byte, 1+handshakeSize)
	c0c1[0] = 9 // not RTMP version 3
	if _, err := clientConn.Write(c0c1); err != nil {
		t.Fatalf("write C0C1: %v", err)
	}

	select {
	case err := <-errCh:
		if err == nil || !strings.Contains(err.Error(), "unsupported RTMP version") {
			t.Fatalf("error = %v, want unsupported version", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handshake did not fail in time")
	}
}

func TestServerHandshakeRejectsComplexC1WithoutDigest(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	errCh := make(chan error, 1)
	go func() { errCh <- ServerHandshakeWithTimeout(serverConn, time.Second) }()

	// Random C1 with a non-zero version field claims the complex scheme but
	// carries no valid digest.
	c0c1 := make([]byte, 1+handshakeSize)
	c0c1[0] = 3
	rand.Read(c0c1[1:])
	c0c1[5] = 9 // version field (bytes 4-7 of C1) non-zero
	if _, err := clientConn.Write(c0c1); err != nil {
		t.Fatalf("write C0C1: %v", err)
	}

	select {
	case err := <-errCh:
		if err == nil || !strings.Contains(err.Error(), "digest") {
			t.Fatalf("error = %v, want digest failure", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handshake did not fail in time")
	}
}

// makeComplexC1 builds a C1 packet with a valid HMAC-SHA256 digest.
func makeComplexC1() []byte {
	c1 := make([]byte, handshakeSize)
	rand.Read(c1)
	c1[4], c1[5], c1[6], c1[7] = 9, 0, 124, 2
	offset := calcDigestOffset(c1[8:12], 12)
	msg := make([]byte, 0, handshakeSize-32)
	msg = append(msg, c1[:offset]...)
	msg = append(msg, c1[offset+32:]...)
	h := hmac.New(sha256.New, genuineFPKey)
	h.Write(msg)
	copy(c1[offset:], h.Sum(nil))
	return c1
}

func TestServerHandshakeComplexDigestSucceeds(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	errCh := make(chan error, 1)
	go func() { errCh <- ServerHandshakeWithTimeout(serverConn, time.Second) }()

	go func() {
		c1 := makeComplexC1()
		if _, err := clientConn.Write(append([]byte{3}, c1...)); err != nil {
			return
		}
		s0s1s2 := make([]byte, 1+2*handshakeSize)
		if _, err := io.ReadFull(clientConn, s0s1s2); err != nil {
			return
		}
		// C2 echoes S1.
		_, _ = clientConn.Write(s0s1s2[1 : 1+handshakeSize])
	}()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("complex handshake: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("complex handshake did not complete in time")
	}
}

func TestServerHandshakeC2Timeout(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	errCh := make(chan error, 1)
	go func() { errCh <- ServerHandshakeWithTimeout(serverConn, 150*time.Millisecond) }()

	// Client completes C0C1 and reads S0S1S2 but never sends C2.
	c0c1 := make([]byte, 1+handshakeSize)
	c0c1[0] = 3
	if _, err := clientConn.Write(c0c1); err != nil {
		t.Fatalf("write C0C1: %v", err)
	}
	s0s1s2 := make([]byte, 1+2*handshakeSize)
	if _, err := io.ReadFull(clientConn, s0s1s2); err != nil {
		t.Fatalf("read S0S1S2: %v", err)
	}

	start := time.Now()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected C2 timeout error")
		}
		if elapsed := time.Since(start); elapsed > 3*time.Second {
			t.Fatalf("handshake took %v to fail, want bounded by timeout", elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("missing C2 did not terminate the handshake")
	}
}

func TestServerHandshakeHalfC1Timeout(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	errCh := make(chan error, 1)
	go func() { errCh <- ServerHandshakeWithTimeout(serverConn, 150*time.Millisecond) }()

	// Client sends only a fragment of C1 and then stalls.
	if _, err := clientConn.Write([]byte{3, 0x01, 0x02, 0x03}); err != nil {
		t.Fatalf("write partial C0C1: %v", err)
	}

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected read timeout for half C1")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("half C1 did not terminate the handshake")
	}
}

// --- chunk layer hardening -------------------------------------------------

func TestChunkReaderRejectsOversizeMessage(t *testing.T) {
	declared := uint32(MaxMessageSize + 1)
	wire := []byte{byte(chunkFmt0<<6 | 4)}
	wire = append(wire, 0, 0, 0) // timestamp
	wire = append(wire, byte(declared>>16), byte(declared>>8), byte(declared))
	wire = append(wire, MsgVideo, 1, 0, 0, 0)

	reader := NewChunkReader(strings.NewReader(string(wire)), DefaultChunkSize)
	if _, err := reader.ReadMessage(); err == nil || !strings.Contains(err.Error(), "exceeds limit") {
		t.Fatalf("error = %v, want message length limit error", err)
	}
}

func TestChunkReaderSetChunkSizeRange(t *testing.T) {
	reader := NewChunkReader(strings.NewReader(""), DefaultChunkSize)
	for _, size := range []int{0, -1, MaxChunkSize + 1} {
		if err := reader.SetChunkSize(size); err == nil {
			t.Errorf("SetChunkSize(%d) accepted, want protocol error", size)
		}
	}
	if err := reader.SetChunkSize(4096); err != nil {
		t.Errorf("SetChunkSize(4096) = %v, want nil", err)
	}
	if err := reader.SetChunkSize(MinChunkSize); err != nil {
		t.Errorf("SetChunkSize(%d) = %v, want nil", MinChunkSize, err)
	}
	if err := reader.SetChunkSize(MaxChunkSize); err != nil {
		t.Errorf("SetChunkSize(%d) = %v, want nil", MaxChunkSize, err)
	}
}

func TestChunkReadConflictCompressedHeaderDropsPartialBuffer(t *testing.T) {
	// fmt0 on csid 4 declaring 4 bytes, only 2 delivered (chunk size 2),
	// then a fmt1 header on the same csid conflicts with the partial message.
	wire := []byte{
		byte(chunkFmt0<<6 | 4),
		0, 0, 100,
		0, 0, 4,
		MsgAudio,
		1, 0, 0, 0,
		0x10, 0x11,
		byte(chunkFmt1<<6 | 4),
		0, 0, 23,
		0, 0, 1,
		MsgAudio,
	}
	reader := NewChunkReader(strings.NewReader(string(wire)), 2)
	if _, err := reader.ReadMessage(); err == nil || !strings.Contains(err.Error(), "incomplete") {
		t.Fatalf("error = %v, want incomplete-message conflict", err)
	}
	if len(reader.buffers) != 0 {
		t.Fatalf("partial buffers retained after conflict: %d csid(s)", len(reader.buffers))
	}
	if reader.headers[4].messageActive {
		t.Fatal("csid 4 still marked message-active after conflict")
	}
}

// --- handler-level protocol errors -----------------------------------------

// runConnectedHandler starts a handler on one end of a pipe and performs the
// connect command exchange from the client end.
func runConnectedHandler(t *testing.T, chunkSize int) (clientConn net.Conn, handler *Handler, errCh <-chan error, cw *ChunkWriter, cr *ChunkReader) {
	t.Helper()
	hub, bus := newTestHub()
	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })

	handler = NewHandler(server, hub, bus, 4096, nil)
	errs := make(chan error, 1)
	go func() { errs <- handler.Handle() }()

	cw = NewChunkWriter(client, DefaultChunkSize)
	cr = NewChunkReader(client, DefaultChunkSize)

	connectPayload, _ := AMF0Encode("connect", float64(1), map[string]any{"app": "live"})
	if err := cw.WriteMessage(3, &Message{TypeID: MsgAMF0Command, Length: uint32(len(connectPayload)), Payload: connectPayload}); err != nil {
		t.Fatalf("write connect: %v", err)
	}
	for range 4 {
		msg, err := cr.ReadMessage()
		if err != nil {
			t.Fatalf("read connect response: %v", err)
		}
		if msg.TypeID == MsgSetChunkSize && len(msg.Payload) >= 4 {
			if err := cr.SetChunkSize(int(binary.BigEndian.Uint32(msg.Payload))); err != nil {
				t.Fatalf("apply server chunk size: %v", err)
			}
		}
	}
	return client, handler, errs, cw, cr
}

func TestHandlerRejectsOutOfRangeSetChunkSize(t *testing.T) {
	for _, size := range []uint32{0, MaxChunkSize + 1, 0x7FFFFFFF} {
		t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
			_, _, errCh, cw, _ := runConnectedHandler(t, 4096)

			payload := make([]byte, 4)
			binary.BigEndian.PutUint32(payload, size)
			if err := cw.WriteMessage(2, &Message{TypeID: MsgSetChunkSize, Length: 4, Payload: payload}); err != nil {
				t.Fatalf("write SetChunkSize: %v", err)
			}

			select {
			case err := <-errCh:
				if err == nil || !strings.Contains(err.Error(), "SetChunkSize") {
					t.Fatalf("Handle() = %v, want SetChunkSize protocol error", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("handler did not terminate on out-of-range SetChunkSize")
			}
		})
	}
}

func TestHandlerAcceptsValidSetChunkSize(t *testing.T) {
	clientConn, _, errCh, cw, cr := runConnectedHandler(t, 4096)

	payload := make([]byte, 4)
	binary.BigEndian.PutUint32(payload, 8192)
	if err := cw.WriteMessage(2, &Message{TypeID: MsgSetChunkSize, Length: 4, Payload: payload}); err != nil {
		t.Fatalf("write SetChunkSize: %v", err)
	}

	// The connection must stay up: a follow-up command still gets a response.
	createPayload, _ := AMF0Encode("createStream", float64(2), nil)
	if err := cw.WriteMessage(3, &Message{TypeID: MsgAMF0Command, Length: uint32(len(createPayload)), Payload: createPayload}); err != nil {
		t.Fatalf("write createStream: %v", err)
	}
	msg, err := cr.ReadMessage()
	if err != nil {
		t.Fatalf("connection dropped after valid SetChunkSize: %v", err)
	}
	vals, _ := AMF0Decode(msg.Payload)
	if len(vals) == 0 || vals[0] != "_result" {
		t.Fatalf("response = %v, want _result", vals)
	}

	select {
	case err := <-errCh:
		t.Fatalf("Handle() returned early: %v", err)
	default:
	}
	clientConn.Close()
	<-errCh
}

// --- end-to-end through the real listener -----------------------------------

// rtmpTestClient is a minimal RTMP client speaking to the real listener.
type rtmpTestClient struct {
	t    *testing.T
	conn net.Conn
	cr   *ChunkReader
	cw   *ChunkWriter
}

func newRTMPTestClient(t *testing.T, addr string) *rtmpTestClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	c := &rtmpTestClient{t: t, conn: conn}
	c.handshake()
	c.cr = NewChunkReader(conn, DefaultChunkSize)
	c.cw = NewChunkWriter(conn, DefaultChunkSize)
	return c
}

func (c *rtmpTestClient) handshake() {
	c.t.Helper()
	c0c1 := make([]byte, 1+handshakeSize)
	c0c1[0] = 3
	rand.Read(c0c1[1:])
	copy(c0c1[5:9], []byte{0, 0, 0, 0}) // simple handshake
	if _, err := c.conn.Write(c0c1); err != nil {
		c.t.Fatalf("write C0C1: %v", err)
	}
	s0s1s2 := make([]byte, 1+2*handshakeSize)
	if _, err := io.ReadFull(c.conn, s0s1s2); err != nil {
		c.t.Fatalf("read S0S1S2: %v", err)
	}
	if s0s1s2[0] != 3 {
		c.t.Fatalf("S0 version = %d, want 3", s0s1s2[0])
	}
	if _, err := c.conn.Write(s0s1s2[1 : 1+handshakeSize]); err != nil {
		c.t.Fatalf("write C2: %v", err)
	}
}

func (c *rtmpTestClient) readMessage() *Message {
	c.t.Helper()
	msg, err := c.cr.ReadMessage()
	if err != nil {
		c.t.Fatalf("read message: %v", err)
	}
	if msg.TypeID == MsgSetChunkSize && len(msg.Payload) >= 4 {
		if err := c.cr.SetChunkSize(int(binary.BigEndian.Uint32(msg.Payload))); err != nil {
			c.t.Fatalf("apply server chunk size: %v", err)
		}
	}
	return msg
}

func (c *rtmpTestClient) sendCommand(vals ...any) {
	c.t.Helper()
	payload, err := AMF0Encode(vals...)
	if err != nil {
		c.t.Fatalf("encode command: %v", err)
	}
	if err := c.cw.WriteMessage(3, &Message{TypeID: MsgAMF0Command, Length: uint32(len(payload)), Payload: payload}); err != nil {
		c.t.Fatalf("write command: %v", err)
	}
}

func (c *rtmpTestClient) connect(app string) {
	c.t.Helper()
	c.sendCommand("connect", float64(1), map[string]any{"app": app})
	for range 4 {
		c.readMessage() // WindowAckSize, PeerBandwidth, SetChunkSize, _result
	}
}

func (c *rtmpTestClient) createStream() {
	c.t.Helper()
	c.sendCommand("createStream", float64(2), nil)
	c.readMessage() // _result
}

func (c *rtmpTestClient) publish(name string) {
	c.t.Helper()
	c.sendCommand("publish", float64(0), nil, name, "live")
	msg := c.readMessage()
	vals, err := AMF0Decode(msg.Payload)
	if err != nil || len(vals) == 0 || vals[0] != "onStatus" {
		c.t.Fatalf("publish response = %v, %v", vals, err)
	}
}

func (c *rtmpTestClient) play(name string) {
	c.t.Helper()
	c.sendCommand("play", float64(0), nil, name)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if err := c.conn.SetReadDeadline(deadline); err != nil {
			c.t.Fatalf("set deadline: %v", err)
		}
		msg, err := c.cr.ReadMessage()
		if err != nil {
			c.t.Fatalf("play: waiting for onStatus: %v", err)
		}
		if msg.TypeID != MsgAMF0Command {
			continue
		}
		vals, _ := AMF0Decode(msg.Payload)
		if len(vals) > 0 && vals[0] == "onStatus" {
			break
		}
	}
	if err := c.conn.SetReadDeadline(time.Time{}); err != nil {
		c.t.Fatalf("clear deadline: %v", err)
	}
}

func (c *rtmpTestClient) sendVideoSequenceHeader() {
	c.t.Helper()
	payload := []byte{0x17, 0x00, 0x00, 0x00, 0x00, 0x01, 0x64, 0x00, 0x28}
	if err := c.cw.WriteMessage(6, &Message{TypeID: MsgVideo, Length: uint32(len(payload)), StreamID: 1, Payload: payload}); err != nil {
		c.t.Fatalf("write video seq header: %v", err)
	}
}

// expectClosedByServer asserts the server closes the connection promptly.
func expectClosedByServer(t *testing.T, conn net.Conn, what string) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	_, err := conn.Read(make([]byte, 1))
	if err == nil {
		t.Fatalf("%s: server kept the connection open", what)
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("%s: server did not close the connection within 3s", what)
	}
}

func startRobustnessServer(t *testing.T) (*core.Server, *Module, string) {
	t.Helper()
	cfg := &config.Config{}
	cfg.RTMP.Enabled = true
	cfg.RTMP.Listen = "127.0.0.1:0"
	cfg.RTMP.ChunkSize = 4096
	cfg.RTMP.HandshakeTimeout = 300 * time.Millisecond
	cfg.Stream.GOPCache = true
	cfg.Stream.GOPCacheNum = 1
	cfg.Stream.RingBufferSize = 256
	cfg.Stream.NoPublisherTimeout = 5 * time.Second

	srv := core.NewServer(cfg)
	m := NewModule()
	srv.RegisterModule(m)
	if err := srv.Init(); err != nil {
		t.Fatalf("server init: %v", err)
	}
	t.Cleanup(srv.Shutdown)
	return srv, m, m.listener.Addr().String()
}

func waitForConnCount(t *testing.T, srv *core.Server, want int64, what string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if got := srv.ConnectionCount(); got == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%s: connection count = %d, want %d", what, srv.ConnectionCount(), want)
}

func TestRTMPServerNormalPublishPlayFlow(t *testing.T) {
	srv, _, addr := startRobustnessServer(t)

	pub := newRTMPTestClient(t, addr)
	pub.connect("live")
	pub.createStream()
	pub.publish("normal")
	pub.sendVideoSequenceHeader()

	player := newRTMPTestClient(t, addr)
	player.connect("live")
	player.createStream()
	player.play("normal")

	stream, ok := srv.StreamHub().Find("live/normal")
	if !ok {
		t.Fatal("stream not registered in hub")
	}
	if stream.Publisher() == nil {
		t.Fatal("publisher not registered")
	}

	pub.conn.Close()
	player.conn.Close()
	waitForConnCount(t, srv, 0, "normal flow teardown")

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if stream.Publisher() == nil && stream.TotalSubscribers() == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("hub registrations not cleaned: publisher=%v subscribers=%d",
		stream.Publisher() != nil, stream.TotalSubscribers())
}

func TestRTMPServerConcurrentMalformedClientsReleaseSlots(t *testing.T) {
	srv, _, addr := startRobustnessServer(t)
	baseline := srv.ConnectionCount()

	const workers = 8
	done := make(chan struct{}, 2*workers)

	// Half of the clients fail the handshake (bad version), the other half
	// complete the handshake and then declare an out-of-range chunk size.
	for i := range workers {
		go func() {
			defer func() { done <- struct{}{} }()
			conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
			if err != nil {
				t.Errorf("dial: %v", err)
				return
			}
			defer conn.Close()
			junk := make([]byte, 1+handshakeSize)
			junk[0] = 0xFF
			if _, err := conn.Write(junk); err != nil {
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			_, _ = conn.Read(make([]byte, 1))
		}()
		go func(i int) {
			defer func() { done <- struct{}{} }()
			conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
			if err != nil {
				t.Errorf("dial: %v", err)
				return
			}
			defer conn.Close()
			c := &rtmpTestClient{t: t, conn: conn}
			c.handshake()
			c.cr = NewChunkReader(conn, DefaultChunkSize)
			c.cw = NewChunkWriter(conn, DefaultChunkSize)
			c.connect("live")
			payload := make([]byte, 4)
			binary.BigEndian.PutUint32(payload, MaxChunkSize+1)
			if err := c.cw.WriteMessage(2, &Message{TypeID: MsgSetChunkSize, Length: 4, Payload: payload}); err != nil {
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			_, _ = conn.Read(make([]byte, 1))
		}(i)
	}
	for range 2 * workers {
		<-done
	}

	waitForConnCount(t, srv, baseline, "after concurrent malformed clients")

	// The listener still accepts a normal publish flow.
	pub := newRTMPTestClient(t, addr)
	pub.connect("live")
	pub.createStream()
	pub.publish("after-storm")
	pub.sendVideoSequenceHeader()
	stream, ok := srv.StreamHub().Find("live/after-storm")
	if !ok || stream.Publisher() == nil {
		t.Fatal("normal publish after concurrent malformed clients failed")
	}
	pub.conn.Close()
	waitForConnCount(t, srv, baseline, "final teardown")
}

func TestRTMPServerTerminatesMalformedClients(t *testing.T) {
	srv, _, addr := startRobustnessServer(t)
	baseline := srv.ConnectionCount()

	// 1. Illegal handshake version.
	badVersion, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	junk := make([]byte, 1+handshakeSize)
	junk[0] = 31
	if _, err := badVersion.Write(junk); err != nil {
		t.Fatalf("write bad version: %v", err)
	}
	expectClosedByServer(t, badVersion, "bad version")
	badVersion.Close()

	// 2. Half handshake: a C0C1 fragment then silence.
	half, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, err := half.Write([]byte{3, 0xAA, 0xBB}); err != nil {
		t.Fatalf("write half handshake: %v", err)
	}
	expectClosedByServer(t, half, "half handshake")
	half.Close()

	// 3. Out-of-range SetChunkSize after a valid handshake + connect.
	badChunk := newRTMPTestClient(t, addr)
	badChunk.connect("live")
	payload := make([]byte, 4) // chunk size 0
	if err := badChunk.cw.WriteMessage(2, &Message{TypeID: MsgSetChunkSize, Length: 4, Payload: payload}); err != nil {
		t.Fatalf("write SetChunkSize 0: %v", err)
	}
	expectClosedByServer(t, badChunk.conn, "SetChunkSize 0")
	badChunk.conn.Close()

	// 4. Oversize declared message length.
	bigMsg := newRTMPTestClient(t, addr)
	bigMsg.connect("live")
	declared := uint32(MaxMessageSize + 1)
	wire := []byte{byte(chunkFmt0<<6 | 4)}
	wire = append(wire, 0, 0, 0)
	wire = append(wire, byte(declared>>16), byte(declared>>8), byte(declared))
	wire = append(wire, MsgVideo, 1, 0, 0, 0)
	if _, err := bigMsg.conn.Write(wire); err != nil {
		t.Fatalf("write oversize header: %v", err)
	}
	expectClosedByServer(t, bigMsg.conn, "oversize message")
	bigMsg.conn.Close()

	// 5. Compressed header conflicting with an incomplete message.
	// The declared length (200) exceeds the server's read chunk size (128),
	// so the first chunk leaves the message incomplete; the fmt1 header that
	// follows on the same csid is a protocol violation.
	conflict := newRTMPTestClient(t, addr)
	conflict.connect("live")
	conflictWire := []byte{
		byte(chunkFmt0<<6 | 4),
		0, 0, 100,
		0, 0, 200,
		MsgAudio,
		1, 0, 0, 0,
	}
	conflictWire = append(conflictWire, make([]byte, DefaultChunkSize)...)
	conflictWire = append(conflictWire,
		byte(chunkFmt1<<6|4),
		0, 0, 23,
		0, 0, 1,
		MsgAudio,
	)
	if _, err := conflict.conn.Write(conflictWire); err != nil {
		t.Fatalf("write conflicting header: %v", err)
	}
	expectClosedByServer(t, conflict.conn, "conflicting compressed header")
	conflict.conn.Close()

	// All malicious connections must be released and the listener must still
	// accept a normal publish flow.
	waitForConnCount(t, srv, baseline, "after malformed clients")

	pub := newRTMPTestClient(t, addr)
	pub.connect("live")
	pub.createStream()
	pub.publish("recovery")
	pub.sendVideoSequenceHeader()
	stream, ok := srv.StreamHub().Find("live/recovery")
	if !ok || stream.Publisher() == nil {
		t.Fatal("normal publish after malformed clients failed")
	}
	pub.conn.Close()
	waitForConnCount(t, srv, baseline, "final teardown")
}
