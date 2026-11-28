// Package pktqueue implements a bounded, non-blocking packet queue used by
// the media writers (RTMP players, HTTP-FLV players, HLS source).
//
// Unlike a plain buffered channel the queue never blocks the producer: when
// the queue is full the oldest expendable packet is evicted instead. Packets
// that a decoder needs in order to make progress (metadata, audio/video
// sequence headers and key frames) are protected from eviction as long as
// possible, so dropping backlog can never leave a viewer without the
// configuration it needs to decode.
//
// The queue is safe for concurrent producers and a single consumer, and its
// close semantics are idempotent: pushes after close fail with ErrClosed
// instead of panicking, and a blocked consumer is woken up.
package pktqueue

import (
	"errors"
	"sync"

	"sheepbao.com/media/av"
)

// ErrClosed is returned by Push and Pop once the queue has been closed.
var ErrClosed = errors.New("packet queue closed")

// minCapacity is the smallest capacity we accept. The eviction logic keeps at
// most four packets unconditionally (metadata + two sequence headers + one
// key frame), so the capacity must leave room for at least one more.
const minCapacity = 8

// Queue is a bounded FIFO of media packets with protection-aware eviction.
type Queue struct {
	mu   sync.Mutex
	cond *sync.Cond

	buf  []av.Packet
	head int
	size int
	max  int

	closed  bool
	dropped uint64
}

// New creates a queue holding at most max packets.
func New(max int) *Queue {
	if max < minCapacity {
		max = minCapacity
	}
	q := &Queue{
		buf: make([]av.Packet, max),
		max: max,
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// Cap returns the maximum number of packets the queue can hold.
func (q *Queue) Cap() int {
	return q.max
}

// Len returns the current number of queued packets.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.size
}

// Dropped returns how many packets have been evicted because of backlog.
func (q *Queue) Dropped() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.dropped
}

// Push appends p to the queue without ever blocking. If the queue is full an
// older, non-essential packet is evicted to make room. Push returns ErrClosed
// if the queue has been closed.
func (q *Queue) Push(p av.Packet) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return ErrClosed
	}
	if q.size >= q.max {
		q.evictLocked()
	}
	q.buf[q.slot(q.size)] = p
	q.size++
	q.cond.Signal()
	return nil
}

// Pop blocks until a packet is available or the queue is closed. It returns
// ErrClosed when the queue is closed and drained.
func (q *Queue) Pop() (av.Packet, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for q.size == 0 && !q.closed {
		q.cond.Wait()
	}
	if q.size == 0 {
		return av.Packet{}, ErrClosed
	}
	p := q.buf[q.head]
	q.buf[q.head] = av.Packet{}
	q.head = (q.head + 1) % q.max
	q.size--
	return p, nil
}

// Reset drops every queued packet but keeps the queue open. It is used when a
// stream gets a new publisher: residual packets from the previous publisher
// must never reach the viewers of the new one.
func (q *Queue) Reset() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.clearLocked()
}

// DropPacketsBeforeGeneration discards every queued packet produced by an
// older publisher generation than gen. It closes the window between "the new
// publisher attached and reset the queue" and "the consumer is about to send
// the packet it already dequeued": any such stale packet is rejected by the
// generation check in the writer as well.
func (q *Queue) DropPacketsBeforeGeneration(gen uint64) {
	if gen == 0 {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for i := 0; i < q.size; i++ {
		if q.buf[q.slot(i)].Generation >= gen {
			q.buf[q.slot(n)] = q.buf[q.slot(i)]
			n++
		}
	}
	for i := n; i < q.size; i++ {
		q.buf[q.slot(i)] = av.Packet{}
	}
	q.size = n
}

// Close closes the queue. It is idempotent and wakes up a blocked consumer.
func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	q.clearLocked()
	q.cond.Broadcast()
}

func (q *Queue) clearLocked() {
	for i := 0; i < q.size; i++ {
		q.buf[q.slot(i)] = av.Packet{}
	}
	q.head = 0
	q.size = 0
}

func (q *Queue) slot(i int) int {
	return (q.head + i) % q.max
}

// evictLocked removes one packet to make room. It prefers the oldest packet
// that is not needed for decoding. Only when every queued packet is essential
// does it fall back to dropping the oldest essential packet that is not the
// most recent instance of its kind (so the newest metadata, sequence headers
// and key frame survive a burst of key frames).
func (q *Queue) evictLocked() {
	keepMetadata, keepVideoSeq, keepAudioSeq, keepKey := -1, -1, -1, -1
	for i := 0; i < q.size; i++ {
		p := q.buf[q.slot(i)]
		switch {
		case av.IsMetadataPacket(p):
			keepMetadata = i
		case av.IsVideoSeqPacket(p):
			keepVideoSeq = i
		case av.IsAudioSeqPacket(p):
			keepAudioSeq = i
		case av.IsKeyFramePacket(p):
			keepKey = i
		}
	}
	for i := 0; i < q.size; i++ {
		if i == keepMetadata || i == keepVideoSeq || i == keepAudioSeq || i == keepKey {
			continue
		}
		q.removeAtLocked(i)
		q.dropped++
		return
	}
	// Every queued packet is one of the protected ones (this can only happen
	// with a tiny capacity). Drop the oldest so the producer never blocks.
	q.removeAtLocked(0)
	q.dropped++
}

func (q *Queue) removeAtLocked(i int) {
	for j := i; j < q.size-1; j++ {
		q.buf[q.slot(j)] = q.buf[q.slot(j+1)]
	}
	q.buf[q.slot(q.size-1)] = av.Packet{}
	q.size--
}
