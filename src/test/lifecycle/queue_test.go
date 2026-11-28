package lifecycle

import (
	"sync"
	"testing"
	"time"

	"sheepbao.com/media/av"
	"sheepbao.com/media/utils/pktqueue"
)

func timeoutAfter(t *testing.T) <-chan time.Time {
	t.Helper()
	return time.After(3 * time.Second)
}

// fakeHeader lets tests build packets that the queue classifies the same way
// the real FLV demuxer does.
type fakeHeader struct {
	video bool
	audio bool

	keyFrame bool
	seq      bool
	aacSeq   bool
}

func (h fakeHeader) SoundFormat() uint8 { return av.SOUND_AAC }
func (h fakeHeader) AACPacketType() uint8 {
	if h.aacSeq {
		return av.AAC_SEQHDR
	}
	return av.AAC_RAW
}
func (h fakeHeader) IsKeyFrame() bool       { return h.keyFrame }
func (h fakeHeader) IsSeq() bool            { return h.seq }
func (h fakeHeader) CodecID() uint8         { return av.VIDEO_H264 }
func (h fakeHeader) CompositionTime() int32 { return 0 }

func metadataPacket(tag byte) av.Packet {
	return av.Packet{IsMetadata: true, Data: []byte{tag}}
}
func videoSeqPacket(tag byte) av.Packet {
	return av.Packet{IsVideo: true, Header: fakeHeader{video: true, keyFrame: true, seq: true}, Data: []byte{tag}}
}
func audioSeqPacket(tag byte) av.Packet {
	return av.Packet{IsAudio: true, Header: fakeHeader{audio: true, aacSeq: true}, Data: []byte{tag}}
}
func keyFramePacket(tag byte) av.Packet {
	return av.Packet{IsVideo: true, Header: fakeHeader{video: true, keyFrame: true}, Data: []byte{tag}}
}
func interPacket(tag byte) av.Packet {
	return av.Packet{IsVideo: true, Header: fakeHeader{video: true}, Data: []byte{tag}}
}
func audioPacket(tag byte) av.Packet {
	return av.Packet{IsAudio: true, Header: fakeHeader{audio: true}, Data: []byte{tag}}
}

func drain(t *testing.T, q *pktqueue.Queue) []av.Packet {
	t.Helper()
	var out []av.Packet
	for q.Len() > 0 {
		p, err := q.Pop()
		if err != nil {
			break
		}
		out = append(out, p)
	}
	q.Close()
	return out
}

// TestQueueKeepsEssentialsOnOverflow verifies that a backlog overflow evicts
// inter frames and audio but never the configuration/reference packets.
func TestQueueKeepsEssentialsOnOverflow(t *testing.T) {
	q := pktqueue.New(16)

	q.Push(metadataPacket('m'))
	q.Push(videoSeqPacket('v'))
	q.Push(audioSeqPacket('a'))
	q.Push(keyFramePacket('k'))

	// Flood with expendable inter frames / audio, far beyond capacity.
	for i := 0; i < 100; i++ {
		q.Push(interPacket(byte(i)))
		q.Push(audioPacket(byte(i)))
	}

	out := drain(t, q)
	var haveMeta, haveVSeq, haveASeq, haveKey bool
	for _, p := range out {
		switch {
		case av.IsMetadataPacket(p):
			haveMeta = true
		case av.IsVideoSeqPacket(p):
			haveVSeq = true
		case av.IsAudioSeqPacket(p):
			haveASeq = true
		case av.IsKeyFramePacket(p):
			haveKey = true
		}
	}
	if !haveMeta {
		t.Error("metadata was dropped")
	}
	if !haveVSeq {
		t.Error("video sequence header was dropped")
	}
	if !haveASeq {
		t.Error("audio sequence header was dropped")
	}
	if !haveKey {
		t.Error("key frame was dropped")
	}
	if q.Dropped() == 0 {
		t.Error("expected backlog drops to be counted")
	}
}

// TestQueueKeepsNewestConfigAfterUpdate covers a codec reconfiguration: when
// several sequence headers are queued the newest one must survive.
func TestQueueKeepsNewestConfigAfterUpdate(t *testing.T) {
	q := pktqueue.New(16)
	q.Push(videoSeqPacket(1))
	q.Push(videoSeqPacket(2))
	q.Push(videoSeqPacket(3))
	for i := 0; i < 100; i++ {
		q.Push(interPacket(byte(i)))
	}

	out := drain(t, q)
	var lastSeq byte
	for _, p := range out {
		if av.IsVideoSeqPacket(p) {
			lastSeq = p.Data[0]
		}
	}
	if lastSeq != 3 {
		t.Errorf("newest video sequence header lost, last=%d", lastSeq)
	}
}

// TestQueuePushAfterClose verifies the closed channel is never written to.
func TestQueuePushAfterClose(t *testing.T) {
	q := pktqueue.New(8)
	q.Close()
	if err := q.Push(interPacket(1)); err != pktqueue.ErrClosed {
		t.Errorf("push after close: got %v, want ErrClosed", err)
	}
	// Double close must not panic.
	q.Close()
	q.Close()
}

// TestQueuePopBlocksUntilPush verifies the consumer wakes on push.
func TestQueuePopBlocksUntilPush(t *testing.T) {
	q := pktqueue.New(8)
	done := make(chan av.Packet, 1)
	go func() {
		p, err := q.Pop()
		if err == nil {
			done <- p
		}
	}()
	q.Push(interPacket(7))
	select {
	case p := <-done:
		if p.Data[0] != 7 {
			t.Errorf("got %d", p.Data[0])
		}
	case <-timeoutAfter(t):
		t.Fatal("pop did not wake")
	}
}

// TestQueueConcurrentPushClose is the crash regression: producers and a closer
// race, which used to panic with "send on closed channel".
func TestQueueConcurrentPushClose(t *testing.T) {
	for round := 0; round < 50; round++ {
		q := pktqueue.New(32)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				for j := 0; j < 200; j++ {
					q.Push(interPacket(byte(j)))
				}
			}(i)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			q.Close()
		}()
		close(start)
		wg.Wait()
	}
}

// TestQueueGenerationFilter verifies residual packets of a replaced publisher
// are discarded while the new publisher's packets survive.
func TestQueueGenerationFilter(t *testing.T) {
	q := pktqueue.New(32)
	old := av.Packet{IsVideo: true, Header: fakeHeader{video: true}, Data: []byte{1}, Generation: 1}
	newer := av.Packet{IsVideo: true, Header: fakeHeader{video: true}, Data: []byte{2}, Generation: 2}
	q.Push(old)
	q.Push(old)
	q.Push(newer)

	q.DropPacketsBeforeGeneration(2)
	out := drain(t, q)
	if len(out) != 1 || out[0].Generation != 2 {
		t.Fatalf("expected only generation 2 packet, got %d packets", len(out))
	}
}
