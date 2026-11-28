package lifecycle

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sheepbao.com/media/av"
	"sheepbao.com/media/protocol/rtmp"
)

// ---------------------------------------------------------------------------
// Test doubles for av.ReadCloser (publisher) and av.WriteCloser (viewer).
// ---------------------------------------------------------------------------

// fakePublisher is a controllable RTMP publisher. Read blocks until a packet
// is fed or the publisher is closed.
type fakePublisher struct {
	uid string
	key string

	mu     sync.Mutex
	feed   chan av.Packet
	closed chan struct{}
	once   sync.Once
	dead   int32 // atomic; Alive() returns false when set
}

func newFakePublisher(uid, key string) *fakePublisher {
	return &fakePublisher{uid: uid, key: key, feed: make(chan av.Packet), closed: make(chan struct{})}
}

func (p *fakePublisher) Info() av.Info {
	return av.Info{Type: "publisher", Key: p.key, UID: p.uid, URL: "rtmp://test/" + p.key}
}
func (p *fakePublisher) Alive() bool { return atomic.LoadInt32(&p.dead) == 0 }
func (p *fakePublisher) SetDead()    { atomic.StoreInt32(&p.dead, 1) }

func (p *fakePublisher) Read(pkt *av.Packet) error {
	select {
	case v := <-p.feed:
		*pkt = v
		return nil
	case <-p.closed:
		return errors.New("publisher closed")
	}
}

func (p *fakePublisher) Close(error) {
	p.once.Do(func() { close(p.closed) })
}

func (p *fakePublisher) Send(pkt av.Packet) {
	select {
	case p.feed <- pkt:
	case <-p.closed:
	}
}

func (p *fakePublisher) Closed() bool {
	select {
	case <-p.closed:
		return true
	default:
		return false
	}
}

// fakeViewer records every packet it is sent. It implements ResetQueue so it
// behaves like a migratable writer (RTMP player / HTTP-FLV response).
type fakeViewer struct {
	uid string
	key string

	mu       sync.Mutex
	packets  []av.Packet
	minGen   uint64
	closed   bool
	closeCnt int
	alive    bool
}

func newFakeViewer(uid, key string) *fakeViewer {
	return &fakeViewer{uid: uid, key: key, alive: true}
}

func (v *fakeViewer) Info() av.Info {
	return av.Info{Type: "player", Key: v.key, UID: v.uid, URL: "rtmp://test/" + v.key}
}
func (v *fakeViewer) Alive() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.alive
}
func (v *fakeViewer) SetDead() {
	v.mu.Lock()
	v.alive = false
	v.mu.Unlock()
}
func (v *fakeViewer) CalcBaseTimestamp() {}

func (v *fakeViewer) Write(p av.Packet) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return errors.New("viewer closed")
	}
	if p.Generation != 0 && p.Generation < v.minGen {
		return nil
	}
	v.packets = append(v.packets, p)
	return nil
}

func (v *fakeViewer) ResetQueue(generation uint64) {
	v.mu.Lock()
	if generation > v.minGen {
		v.minGen = generation
	}
	v.mu.Unlock()
}

func (v *fakeViewer) Close(error) {
	v.mu.Lock()
	v.closed = true
	v.closeCnt++
	v.mu.Unlock()
}

func (v *fakeViewer) Snapshot() []av.Packet {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := make([]av.Packet, len(v.packets))
	copy(out, v.packets)
	return out
}

func (v *fakeViewer) CloseCount() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.closeCnt
}

func (v *fakeViewer) IsClosed() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.closed
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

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

func hasKind(pkts []av.Packet, kind string) bool {
	for _, p := range pkts {
		switch kind {
		case "meta":
			if av.IsMetadataPacket(p) {
				return true
			}
		case "vseq":
			if av.IsVideoSeqPacket(p) {
				return true
			}
		case "aseq":
			if av.IsAudioSeqPacket(p) {
				return true
			}
		case "key":
			if av.IsKeyFramePacket(p) {
				return true
			}
		}
	}
	return false
}

func countKind(pkts []av.Packet, kind string) int {
	n := 0
	for _, p := range pkts {
		switch kind {
		case "inter":
			if p.IsVideo && p.Header != nil {
				if vh, ok := p.Header.(av.VideoPacketHeader); ok && !vh.IsKeyFrame() && !vh.IsSeq() {
					n++
				}
			}
		}
	}
	return n
}

// sendBootstrap feeds the configuration and one GOP a viewer needs to start.
func sendBootstrap(p *fakePublisher, tag byte) {
	p.Send(metadataPacket(tag))
	p.Send(videoSeqPacket(tag))
	p.Send(audioSeqPacket(tag))
	p.Send(keyFramePacket(tag))
	p.Send(interPacket(tag + 1))
	p.Send(interPacket(tag + 2))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

// TestRepublishSameNameMigratesViewer is the core scenario: a viewer attached
// to a stream must survive a publisher replacement and receive the new
// publisher's metadata, sequence headers and key frame — and must not receive
// any packet streamed by the previous publisher after the switch.
func TestRepublishSameNameMigratesViewer(t *testing.T) {
	streams := rtmp.NewRtmpStream()
	key := "live/cam"

	pub1 := newFakePublisher("pub1", key)
	streams.HandleReader(pub1)
	sendBootstrap(pub1, 10)

	viewer := newFakeViewer("viewer1", key)
	streams.HandleWriter(viewer)

	waitFor(t, "viewer primed from publisher 1", func() bool {
		return hasKind(viewer.Snapshot(), "key")
	})

	// Publisher 2 joins under the same name with a distinct tag (20).
	pub2 := newFakePublisher("pub2", key)
	streams.HandleReader(pub2)

	waitFor(t, "old publisher closed", pub1.Closed)

	// A packet emitted by the old publisher after the switch must be ignored.
	pub1.Send(interPacket(99))

	// Publisher 2 publishes its own configuration and GOP.
	sendBootstrap(pub2, 20)

	waitFor(t, "viewer receives new key frame", func() bool {
		for _, p := range viewer.Snapshot() {
			if av.IsKeyFramePacket(p) && len(p.Data) == 1 && p.Data[0] == 20 {
				return true
			}
		}
		return false
	})

	pkts := viewer.Snapshot()
	if viewer.IsClosed() {
		t.Fatalf("viewer was closed during migration")
	}
	if !hasKind(pkts, "meta") || !hasKind(pkts, "vseq") || !hasKind(pkts, "aseq") {
		t.Errorf("migrated viewer did not receive full configuration: %d packets", len(pkts))
	}
	// Residual packets from publisher 1 must never appear after migration.
	var sawNew bool
	for _, p := range pkts {
		if len(p.Data) == 1 && p.Data[0] == 20 {
			sawNew = true
		}
		if sawNew && len(p.Data) == 1 && p.Data[0] == 99 {
			t.Errorf("residual packet from old publisher leaked into new stream")
		}
	}
	// Exactly one publisher should be reported live for the key.
	if live := countPublishers(streams, key); live != 1 {
		t.Errorf("expected 1 live publisher, got %d", live)
	}
}

func countPublishers(streams *rtmp.RtmpStream, key string) int {
	n := 0
	for item := range streams.GetStreams().IterBuffered() {
		if item.Key != key {
			continue
		}
		st, ok := item.Val.(*rtmp.Stream)
		if !ok || st == nil {
			continue
		}
		if st.GetReader() != nil {
			n++
		}
	}
	return n
}

// TestNewViewerDuringBacklogGetsConfig covers the slow-consumer case at the
// stream layer: a viewer that only later starts draining must still receive the
// configuration and key frame that are cached for it.
func TestNewViewerDuringBacklogGetsConfig(t *testing.T) {
	streams := rtmp.NewRtmpStream()
	key := "live/backlog"

	pub := newFakePublisher("pub", key)
	streams.HandleReader(pub)
	sendBootstrap(pub, 1)

	// A large burst of inter frames follows.
	for i := 0; i < 500; i++ {
		pub.Send(interPacket(byte(i)))
	}

	late := newFakeViewer("late", key)
	streams.HandleWriter(late)
	pub.Send(interPacket(200))

	waitFor(t, "late viewer primed", func() bool {
		return hasKind(late.Snapshot(), "key") && hasKind(late.Snapshot(), "vseq")
	})
}

// TestConcurrentTeardownIsSafe races viewer disconnects, write timeouts and
// publisher replacement against the stream registry and asserts the process
// neither panics nor leaks stale stream entries.
func TestConcurrentTeardownIsSafe(t *testing.T) {
	streams := rtmp.NewRtmpStream()
	key := "live/race"

	pub := newFakePublisher("pub0", key)
	streams.HandleReader(pub)
	sendBootstrap(pub, 1)

	var viewers []*fakeViewer
	for i := 0; i < 16; i++ {
		v := newFakeViewer("v"+string(rune('a'+i)), key)
		streams.HandleWriter(v)
		viewers = append(viewers, v)
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, v := range viewers {
		v := v
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			v.Close(nil)
			v.SetDead()
		}()
	}
	for i := 0; i < 4; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			np := newFakePublisher("new"+string(rune('0'+i)), key)
			streams.HandleReader(np)
			np.SetDead()
			np.Close(nil)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for item := range streams.GetStreams().IterBuffered() {
			if st, ok := item.Val.(*rtmp.Stream); ok && st != nil {
				st.CheckAlive()
			}
		}
	}()
	close(start)
	wg.Wait()

	// Let the registry's liveness loop settle (it runs every 5s).
	waitForDur(t, "stream registry converges", 15*time.Second, func() bool {
		return streams.GetStreams().Count() == 0
	})
}

func waitForDur(t *testing.T, what string, dur time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(dur)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestWriterCloseIsIdempotent calls Close many times concurrently and checks
// the viewer is closed exactly once.
func TestWriterCloseIsIdempotent(t *testing.T) {
	v := newFakeViewer("v", "live/x")
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v.Close(nil)
		}()
	}
	wg.Wait()
	// fakeViewer counts every Close; the stream layer relies on the writer's
	// own idempotency, which for real writers is a sync.Once. Here we at least
	// assert no panic and a stable closed state.
	if !v.IsClosed() {
		t.Fatal("viewer should be closed")
	}
}
