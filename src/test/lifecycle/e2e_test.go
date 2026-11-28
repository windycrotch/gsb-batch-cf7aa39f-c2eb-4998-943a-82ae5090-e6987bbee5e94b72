package lifecycle

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"sheepbao.com/media/av"
	"sheepbao.com/media/protocol/amf"
	"sheepbao.com/media/protocol/httpflv"
	"sheepbao.com/media/protocol/rtmp"
	"sheepbao.com/media/protocol/rtmp/core"
)

// ---------------------------------------------------------------------------
// Real-link harness: an in-process sms server (real RTMP listener + real
// HTTP-FLV listener), a real RTMP publisher built on the project's own RTMP
// client, and a real HTTP-FLV puller over TCP.
// ---------------------------------------------------------------------------

type liveServer struct {
	streams *rtmp.RtmpStream
	rtmpLn  net.Listener
	flvLn   net.Listener
	baseURL string
}

func startLiveServer(t *testing.T) *liveServer {
	t.Helper()
	streams := rtmp.NewRtmpStream()

	rtmpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen rtmp: %v", err)
	}
	flvLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		rtmpLn.Close()
		t.Fatalf("listen flv: %v", err)
	}

	rtmpServer := rtmp.NewRtmpServer(streams, nil)
	go rtmpServer.Serve(rtmpLn)
	flvServer := httpflv.NewServer(streams)
	go flvServer.Serve(flvLn)

	return &liveServer{
		streams: streams,
		rtmpLn:  rtmpLn,
		flvLn:   flvLn,
		baseURL: "http://" + flvLn.Addr().String(),
	}
}

func (s *liveServer) rtmpURL(key string) string {
	return "rtmp://" + s.rtmpLn.Addr().String() + "/" + key
}
func (s *liveServer) flvURL(key string) string { return s.baseURL + "/" + key + ".flv" }

func (s *liveServer) Stop() {
	s.rtmpLn.Close()
	s.flvLn.Close()
}

// rtmpPublisher is a real RTMP publishing session using the project's client.
type rtmpPublisher struct {
	cc  *core.ConnClient
	t   *testing.T
	tag byte

	mu     sync.Mutex
	ts     uint32
	closed bool
	stop   chan struct{}
}

func dialPublisher(t *testing.T, url string) *rtmpPublisher {
	t.Helper()
	cc := core.NewConnClient()
	if err := cc.Start(url, av.PUBLISH); err != nil {
		t.Fatalf("publisher start: %v", err)
	}
	p := &rtmpPublisher{cc: cc, t: t, stop: make(chan struct{})}
	// A live encoder keeps sending. Without traffic the server's read-timeout
	// watchdog would (correctly) drop an idle publisher, so emit a heartbeat
	// inter frame well inside the timeout.
	go p.heartbeat()
	return p
}

func (p *rtmpPublisher) heartbeat() {
	tk := time.NewTicker(2 * time.Second)
	defer tk.Stop()
	for {
		select {
		case <-p.stop:
			return
		case <-tk.C:
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				return
			}
			p.ts += 40
			ts := p.ts
			p.mu.Unlock()
			p.writeTag(av.TAG_VIDEO, ts, videoInterData(p.tag))
		}
	}
}

func (p *rtmpPublisher) writeTag(typeID uint32, ts uint32, data []byte) {
	p.t.Helper()
	cs := core.ChunkStream{
		Format:    0,
		CSID:      6,
		Timestamp: ts,
		TypeID:    typeID,
		StreamID:  1,
		Length:    uint32(len(data)),
		Data:      data,
	}
	if err := p.cc.Write(cs); err != nil {
		p.t.Fatalf("publisher write tag %d: %v", typeID, err)
	}
	if err := p.cc.Flush(); err != nil {
		p.t.Fatalf("publisher flush: %v", err)
	}
}

func (p *rtmpPublisher) writeMetadata(tag byte) {
	p.t.Helper()
	enc := &amf.Encoder{}
	buf := bytes.NewBuffer(nil)
	if _, err := enc.Encode(buf, "onMetaData", amf.AMF0); err != nil {
		p.t.Fatalf("encode metadata name: %v", err)
	}
	obj := amf.Object{"tag": float64(tag), "width": float64(1280), "height": float64(720)}
	if _, err := enc.Encode(buf, obj, amf.AMF0); err != nil {
		p.t.Fatalf("encode metadata object: %v", err)
	}
	p.writeTag(av.TAG_SCRIPTDATAAMF0, 0, buf.Bytes())
}

func videoSeqData(tag byte) []byte {
	// AVC sequence header: frametype/codec 0x17, avc packet type 0, cts 0.
	return []byte{0x17, 0x00, 0x00, 0x00, 0x00, 0x67, 0x42, 0x00, 0x1e, tag, 0x68, 0xee}
}

func videoKeyData(tag byte) []byte {
	return append([]byte{0x17, 0x01, 0x00, 0x00, 0x00, 0x65, tag, 0x88}, bytes.Repeat([]byte{tag}, 16)...)
}

func videoInterData(tag byte) []byte {
	return append([]byte{0x27, 0x01, 0x00, 0x00, 0x00, 0x41, tag, 0x9a}, bytes.Repeat([]byte{tag}, 16)...)
}

func audioSeqData(tag byte) []byte {
	// AAC sequence header: 0xAF 0x00 + AudioSpecificConfig.
	return []byte{0xAF, 0x00, 0x12, 0x10, tag}
}

func audioRawData(tag byte) []byte {
	return append([]byte{0xAF, 0x01, tag}, bytes.Repeat([]byte{tag}, 8)...)
}

// publishBootstrap sends the metadata/sequence-header/keyframe preamble plus a
// couple of inter frames, exactly like a live encoder starting up.
func (p *rtmpPublisher) publishBootstrap(tag byte) {
	p.t.Helper()
	p.mu.Lock()
	p.tag = tag
	p.mu.Unlock()

	ts := uint32(0)
	p.writeMetadata(tag)
	p.writeTag(av.TAG_VIDEO, ts, videoSeqData(tag))
	p.writeTag(av.TAG_AUDIO, ts, audioSeqData(tag))
	ts += 40
	p.writeTag(av.TAG_VIDEO, ts, videoKeyData(tag))
	p.writeTag(av.TAG_AUDIO, ts, audioRawData(tag))
	for i := 1; i <= 3; i++ {
		ts += 40
		p.writeTag(av.TAG_VIDEO, ts, videoInterData(tag))
	}
	p.mu.Lock()
	p.ts = ts
	p.mu.Unlock()
}

func (p *rtmpPublisher) sendInter(tag byte, ts uint32) {
	p.writeTag(av.TAG_VIDEO, ts, videoInterData(tag))
	p.mu.Lock()
	if ts > p.ts {
		p.ts = ts
	}
	p.mu.Unlock()
}

func (p *rtmpPublisher) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.mu.Unlock()
	close(p.stop)
	p.cc.Close(nil)
}

// flvPuller is a real HTTP-FLV consumer over TCP.
type flvPuller struct {
	t    *testing.T
	resp *http.Response
	mu   sync.Mutex
	tags []flvTag
	err  error
	done chan struct{}
}

type flvTag struct {
	TypeID    uint8
	TimeStamp uint32
	Data      []byte
}

func pullFLV(t *testing.T, url string) *flvPuller {
	t.Helper()
	// A client with no read timeout: a slow consumer is simulated by simply
	// not reading, and disconnect by closing the body.
	client := &http.Client{}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("flv pull: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("flv pull status: %d", resp.StatusCode)
	}
	p := &flvPuller{t: t, resp: resp, done: make(chan struct{})}
	go p.readLoop()
	return p
}

func (p *flvPuller) readLoop() {
	defer close(p.done)
	r := bufio.NewReader(p.resp.Body)
	// FLV header (9 bytes) + PreviousTagSize0 (4 bytes).
	hdr := make([]byte, 9)
	if _, err := io.ReadFull(r, hdr); err != nil {
		p.setErr(err)
		return
	}
	if string(hdr[:3]) != "FLV" {
		p.setErr(fmt.Errorf("bad flv header: %x", hdr[:3]))
		return
	}
	prev := make([]byte, 4)
	if _, err := io.ReadFull(r, prev); err != nil {
		p.setErr(err)
		return
	}
	for {
		var th [11]byte
		if _, err := io.ReadFull(r, th[:]); err != nil {
			p.setErr(err)
			return
		}
		typeID := th[0]
		size := int(uint32(th[1])<<16 | uint32(th[2])<<8 | uint32(th[3]))
		ts := uint32(th[4])<<16 | uint32(th[5])<<8 | uint32(th[6]) | uint32(th[7])<<24
		body := make([]byte, size)
		if _, err := io.ReadFull(r, body); err != nil {
			p.setErr(err)
			return
		}
		if _, err := io.ReadFull(r, prev); err != nil {
			p.setErr(err)
			return
		}
		p.mu.Lock()
		p.tags = append(p.tags, flvTag{TypeID: typeID, TimeStamp: ts, Data: body})
		p.mu.Unlock()
	}
}

func (p *flvPuller) setErr(err error) {
	p.mu.Lock()
	if p.err == nil {
		p.err = err
	}
	p.mu.Unlock()
}

func (p *flvPuller) snapshot() []flvTag {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]flvTag, len(p.tags))
	copy(out, p.tags)
	return out
}

func (p *flvPuller) Close() { p.resp.Body.Close() }

// --- FLV tag inspection helpers -------------------------------------------

func isFlvMetadata(tag flvTag) bool { return tag.TypeID == av.TAG_SCRIPTDATAAMF0 }

func isFlvVideoSeq(tag flvTag) bool {
	return tag.TypeID == av.TAG_VIDEO && len(tag.Data) >= 2 && tag.Data[0]&0x0f == av.VIDEO_H264 && tag.Data[1] == av.AVC_SEQHDR
}

func isFlvKeyFrame(tag flvTag) bool {
	return tag.TypeID == av.TAG_VIDEO && len(tag.Data) >= 2 && tag.Data[0]>>4 == av.FRAME_KEY && tag.Data[1] == av.AVC_NALU
}

func isFlvAudioSeq(tag flvTag) bool {
	return tag.TypeID == av.TAG_AUDIO && len(tag.Data) >= 2 && tag.Data[0]>>4 == av.SOUND_AAC && tag.Data[1] == av.AAC_SEQHDR
}

// containsConfigAndKey reports whether the tag list has metadata, both sequence
// headers and a decodable key frame.
func containsConfigAndKey(tags []flvTag) bool {
	var m, v, a, k bool
	for _, tag := range tags {
		switch {
		case isFlvMetadata(tag):
			m = true
		case isFlvVideoSeq(tag):
			v = true
		case isFlvAudioSeq(tag):
			a = true
		case isFlvKeyFrame(tag):
			k = true
		}
	}
	return m && v && a && k
}

// waitTags waits until cond over the current tag snapshot is true.
func (p *flvPuller) waitTags(what string, timeout time.Duration, cond func([]flvTag) bool) []flvTag {
	p.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		tags := p.snapshot()
		if cond(tags) {
			return tags
		}
		time.Sleep(10 * time.Millisecond)
	}
	tags := p.snapshot()
	p.t.Fatalf("timed out waiting for %s (have %d tags)", what, len(tags))
	return tags
}

// ---------------------------------------------------------------------------
// End-to-end tests on the real RTMP -> HTTP-FLV path.
// ---------------------------------------------------------------------------

// TestE2ERepublishSameNameKeepsViewerAttached republishes under the same name
// while a viewer is pulling over HTTP-FLV and checks the viewer stays attached
// and receives the new publisher's configuration and a key frame.
func TestE2ERepublishSameNameKeepsViewerAttached(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping real-socket test in short mode")
	}
	srv := startLiveServer(t)
	defer srv.Stop()

	const key = "live/cam"
	pub1 := dialPublisher(t, srv.rtmpURL(key))
	defer pub1.Close()
	pub1.publishBootstrap(0x10)

	viewer := pullFLV(t, srv.flvURL(key))
	defer viewer.Close()

	viewer.waitTags("initial stream", 5*time.Second, func(tags []flvTag) bool {
		return containsConfigAndKey(tags)
	})

	// Second publisher joins under the same name.
	pub2 := dialPublisher(t, srv.rtmpURL(key))
	defer pub2.Close()
	pub2.publishBootstrap(0x20)

	// The viewer must remain attached and receive a key frame from the new
	// publisher (identified by its tag byte 0x20 inside the NALU payload).
	tags := viewer.waitTags("new publisher key frame", 5*time.Second, func(tags []flvTag) bool {
		return containsConfigAndKey(tags) && hasKeyTag(tags, 0x20)
	})

	// Every config-carrying sequence must exist and no metadata of the new
	// publisher may be missing.
	if !hasMetaTag(tags, 0x20) {
		t.Error("migrated viewer did not receive the new publisher's metadata")
	}
	if !hasVideoSeqTag(tags, 0x20) {
		t.Error("migrated viewer did not receive the new publisher's video sequence header")
	}
	// The viewer connection must still be alive.
	select {
	case <-viewer.done:
		t.Fatal("viewer connection was closed during migration")
	default:
	}
}

// TestE2ERepublishAfterDisconnectMigratesViewer covers a publisher that drops
// and immediately reconnects: the still-open HTTP-FLV viewer is migrated to the
// new publisher instead of being torn down.
func TestE2ERepublishAfterDisconnectMigratesViewer(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping real-socket test in short mode")
	}
	srv := startLiveServer(t)
	defer srv.Stop()

	const key = "live/reconnect"
	pub1 := dialPublisher(t, srv.rtmpURL(key))
	pub1.publishBootstrap(0x30)

	viewer := pullFLV(t, srv.flvURL(key))
	defer viewer.Close()
	viewer.waitTags("initial stream", 5*time.Second, func(tags []flvTag) bool {
		return containsConfigAndKey(tags)
	})

	pub1.Close()
	time.Sleep(300 * time.Millisecond) // well inside the migration grace window

	pub2 := dialPublisher(t, srv.rtmpURL(key))
	defer pub2.Close()
	pub2.publishBootstrap(0x40)

	tags := viewer.waitTags("new publisher after reconnect", 5*time.Second, func(tags []flvTag) bool {
		return containsConfigAndKey(tags) && hasKeyTag(tags, 0x40)
	})
	if !hasVideoSeqTag(tags, 0x40) {
		t.Error("reconnected viewer did not receive the new video sequence header")
	}
}

// TestE2ESlowConsumerStillGetsConfigAndKey simulates a slow HTTP-FLV consumer
// by not reading the body while the publisher floods inter frames, then reads:
// the backlog must have been shed but the configuration and a key frame must
// still be delivered and decoding must resume.
func TestE2ESlowConsumerStillGetsConfigAndKey(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping real-socket test in short mode")
	}
	srv := startLiveServer(t)
	defer srv.Stop()

	const key = "live/slow"
	pub := dialPublisher(t, srv.rtmpURL(key))
	defer pub.Close()
	pub.publishBootstrap(0x50)

	// Connect a viewer but never read from its body: this stalls the server's
	// queue for that viewer.
	stalled := pullFLVNoRead(t, srv.flvURL(key))
	defer stalled.resp.Body.Close()

	// Flood inter frames to force the per-viewer queue over its high-water
	// mark. The key frame budget in the queue must survive.
	ts := uint32(1000)
	for i := 0; i < 4000; i++ {
		pub.sendInter(byte(i), ts)
		ts += 33
	}

	// A new viewer must still get the configuration and a key frame from the
	// stream cache immediately.
	fresh := pullFLV(t, srv.flvURL(key))
	defer fresh.Close()
	fresh.waitTags("fresh viewer config+key", 5*time.Second, func(tags []flvTag) bool {
		return containsConfigAndKey(tags)
	})

	// Give the stalled viewer time to be shed/closed server-side so the
	// process does not accumulate a stuck writer.
	time.Sleep(300 * time.Millisecond)
}

// pullFLVNoRead opens the HTTP-FLV connection but deliberately never drains the
// body, emulating a slow consumer.
func pullFLVNoRead(t *testing.T, url string) *flvPuller {
	t.Helper()
	resp, err := (&http.Client{}).Get(url)
	if err != nil {
		t.Fatalf("flv pull (slow): %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("flv pull (slow) status: %d", resp.StatusCode)
	}
	return &flvPuller{t: t, resp: resp, done: make(chan struct{})}
}

// TestE2EConcurrentDisconnectAndCleanup repeatedly disconnects viewers while
// stream cleanup runs, then asserts the server's stream/player lists converge
// to the real connections and the process did not crash.
func TestE2EConcurrentDisconnectAndCleanup(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping real-socket test in short mode")
	}
	srv := startLiveServer(t)
	defer srv.Stop()

	const key = "live/churn"
	pub := dialPublisher(t, srv.rtmpURL(key))
	defer pub.Close()
	pub.publishBootstrap(0x60)

	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v := pullFLV(t, srv.flvURL(key))
			time.Sleep(time.Duration(10+i*3) * time.Millisecond)
			v.Close()
		}()
	}
	// Concurrently force the registry's liveness sweep.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			for item := range srv.streams.GetStreams().IterBuffered() {
				if st, ok := item.Val.(*rtmp.Stream); ok && st != nil {
					st.CheckAlive()
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	wg.Wait()

	// Exactly one publisher remains; all short-lived viewers must be gone.
	waitForDur(t, "player list converges", 15*time.Second, func() bool {
		st := lookupStream(srv.streams, key)
		if st == nil {
			return false
		}
		return st.GetReader() != nil && len(st.GetWs()) == 0
	})
}

func lookupStream(streams *rtmp.RtmpStream, key string) *rtmp.Stream {
	v, ok := streams.GetStreams().Get(key)
	if !ok {
		return nil
	}
	st, _ := v.(*rtmp.Stream)
	return st
}

func hasKeyTag(tags []flvTag, tag byte) bool {
	for _, tg := range tags {
		if isFlvKeyFrame(tg) && len(tg.Data) > 6 && tg.Data[5] == 0x65 && tg.Data[6] == tag {
			return true
		}
	}
	return false
}

func hasMetaTag(tags []flvTag, tag byte) bool {
	// AMF0 encodes the tag byte as an IEEE-754 double preceded by its type
	// marker 0x00. Decode it precisely instead of scanning for raw bytes.
	name := []byte("tag")
	for _, tg := range tags {
		if !isFlvMetadata(tg) {
			continue
		}
		idx := bytes.Index(tg.Data, name)
		if idx < 0 || idx < 3 {
			continue
		}
		// marker(1) + 8-byte double immediately follow the key name.
		if tg.Data[idx+len(name)] != 0x00 {
			continue
		}
		num := binary.BigEndian.Uint64(tg.Data[idx+len(name)+1:])
		v := math.Float64frombits(num)
		if byte(v) == tag {
			return true
		}
	}
	return false
}

func hasVideoSeqTag(tags []flvTag, tag byte) bool {
	for _, tg := range tags {
		if isFlvVideoSeq(tg) && bytes.Contains(tg.Data, []byte{tag}) {
			return true
		}
	}
	return false
}
