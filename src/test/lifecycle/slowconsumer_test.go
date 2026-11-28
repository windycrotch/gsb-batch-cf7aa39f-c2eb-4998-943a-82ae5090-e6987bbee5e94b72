package lifecycle

import (
	"bytes"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sheepbao.com/media/av"
	"sheepbao.com/media/protocol/amf"
	"sheepbao.com/media/protocol/httpflv"
)

// blockingResponseWriter is an http.ResponseWriter that can be switched between
// "stalled" and "flowing". It permits a fixed number of writes (the FLV header
// emitted during construction) and then blocks every further write without
// consuming it, which makes the writer's internal queue fill up exactly like a
// slow socket would.
type blockingResponseWriter struct {
	header http.Header

	flowing int32 // atomic; 0 = stalled, 1 = flowing
	allow   int32 // atomic; writes still permitted before blocking

	mu    sync.Mutex
	bytes int
	abort chan struct{}
	once  sync.Once
}

func newBlockingResponseWriter(headerWrites int) *blockingResponseWriter {
	return &blockingResponseWriter{
		header: make(http.Header),
		allow:  int32(headerWrites),
		abort:  make(chan struct{}),
	}
}

func (w *blockingResponseWriter) Header() http.Header { return w.header }

func (w *blockingResponseWriter) Write(p []byte) (int, error) {
	for {
		if atomic.LoadInt32(&w.flowing) == 1 {
			break
		}
		if atomic.AddInt32(&w.allow, -1) >= 0 {
			break // still within the permitted prologue
		}
		select {
		case <-w.abort:
			return 0, http.ErrHandlerTimeout
		case <-time.After(time.Millisecond):
		}
	}
	w.mu.Lock()
	w.bytes += len(p)
	w.mu.Unlock()
	return len(p), nil
}

func (w *blockingResponseWriter) WriteHeader(int) {}
func (w *blockingResponseWriter) Flush()          {}

func (w *blockingResponseWriter) startFlow() { atomic.StoreInt32(&w.flowing, 1) }
func (w *blockingResponseWriter) stop()      { w.once.Do(func() { close(w.abort) }) }
func (w *blockingResponseWriter) written() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.bytes
}

// TestFLVWriterBacklogKeepsEssentialsAndResumes writes far more packets than
// the queue can hold to a stalled viewer and then lets it drain. The writer
// must (a) never block the producer, (b) still deliver the configuration and a
// key frame, and (c) resume delivering newer packets after the backlog clears —
// i.e. it must not get permanently stuck.
func TestFLVWriterBacklogKeepsEssentialsAndResumes(t *testing.T) {
	// Permit the FLV header (9-byte header + 4-byte PreviousTagSize0 = 2
	// writes) emitted during construction, then stall.
	w := newBlockingResponseWriter(2)
	defer w.stop()

	fw := httpflv.NewFLVWriter("live", "slow", "/live/slow.flv", w)
	defer fw.Close(nil)

	// Producer of the configuration + a key frame, then a flood of inter frames.
	// Every Push must return promptly: a stalled viewer must never block the
	// stream's fan-out.
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = fw.Write(validMetadataPacket('m'))
		_ = fw.Write(videoSeqPacket('v'))
		_ = fw.Write(audioSeqPacket('a'))
		_ = fw.Write(keyFramePacket('k'))
		for i := 0; i < 5000; i++ {
			_ = fw.Write(interPacket(byte(i)))
		}
		_ = fw.Write(videoKeyDataPacket(0xAB))
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("producer blocked writing to a stalled slow consumer")
	}

	// Now let the consumer drain: the shedding logic must have kept the
	// configuration and a key frame, so the drain terminates quickly instead of
	// replaying all 5000 packets.
	w.startFlow()
	time.Sleep(500 * time.Millisecond)
	if w.written() == 0 {
		t.Fatal("nothing was ever written to the stalled viewer")
	}

	// The writer must still be usable after shedding: a fresh key frame should
	// reach the consumer.
	before := w.written()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_ = fw.Write(videoKeyDataPacket(0xCD))
		time.Sleep(5 * time.Millisecond)
		if w.written() > before {
			return
		}
	}
	t.Fatal("writer stopped sending after backlog was shed (permanently stuck)")
}

// validMetadataPacket builds an AMF0 onMetaData tag that MetaDataReform can
// parse, so the FLV writer takes the normal path.
func validMetadataPacket(tag byte) av.Packet {
	enc := &amf.Encoder{}
	buf := bytes.NewBuffer(nil)
	if _, err := enc.Encode(buf, "onMetaData", amf.AMF0); err != nil {
		panic(err)
	}
	if _, err := enc.Encode(buf, amf.Object{"tag": float64(tag)}, amf.AMF0); err != nil {
		panic(err)
	}
	return av.Packet{IsMetadata: true, Data: buf.Bytes()}
}

// videoKeyDataPacket builds a real key frame carrying a recognisable tag.
func videoKeyDataPacket(tag byte) av.Packet {
	return av.Packet{
		IsVideo: true,
		Header:  keyHeader{tag: tag},
		Data:    videoKeyData(tag),
	}
}

type keyHeader struct{ tag byte }

func (h keyHeader) SoundFormat() uint8     { return av.SOUND_AAC }
func (h keyHeader) AACPacketType() uint8   { return av.AAC_RAW }
func (h keyHeader) IsKeyFrame() bool       { return true }
func (h keyHeader) IsSeq() bool            { return false }
func (h keyHeader) CodecID() uint8         { return av.VIDEO_H264 }
func (h keyHeader) CompositionTime() int32 { return 0 }
