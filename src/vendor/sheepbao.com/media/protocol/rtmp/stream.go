package rtmp

import (
	"errors"
	"sync"
	"time"

	"sheepbao.com/glog"
	"sheepbao.com/media/av"
	"sheepbao.com/media/protocol/rtmp/cache"
	"sheepbao.com/media/utils/cmap"
)

var (
	EmptyID = ""

	// ErrStreamClosed is used when a stream (or a viewer of it) is torn down.
	ErrStreamClosed = errors.New("stream closed")
	// ErrPublisherReplaced marks the reader of a publisher that was superseded
	// by a new publisher using the same stream name.
	ErrPublisherReplaced = errors.New("replaced by a new publisher")
	// ErrReadTimeout marks a publisher whose socket stopped producing data.
	ErrReadTimeout = errors.New("read timeout")
	// ErrWriteTimeout marks a viewer whose socket stopped draining its queue.
	ErrWriteTimeout = errors.New("write timeout")
)

// publisherGrace is how long request-scoped viewers (HTTP-FLV responses,
// internal pulls) are kept after their publisher disappears. It gives a
// publisher that reconnects under the same name a chance to take over the
// stream and migrate those viewers instead of dropping them; if no publisher
// arrives, the viewers are closed so their connections converge.
var publisherGrace = 2 * time.Second

// queueResetter is implemented by writers that buffer packets internally and
// can discard the backlog when the stream they follow is replaced. The
// generation argument lets the writer reject packets that were produced by the
// previous publisher but already left the stream's fan-out.
type queueResetter interface {
	ResetQueue(generation uint64)
}

// RtmpStream is the registry of live streams, keyed by "app/streamName".
//
// A single Stream object usually outlives the publishers that feed it: when a
// new publisher publishes under a name that is already live, the stream
// supersedes its reader and re-initialises its viewers instead of building a
// second, competing stream object. That keeps viewers attached to the name
// they asked for while guaranteeing that no packet from the previous publisher
// is ever delivered to viewers of the new one.
type RtmpStream struct {
	streams cmap.ConcurrentMap
	// mu serialises stream creation/supersede against removal by CheckAlive so
	// that a freshly used stream can never be pruned from under its owner.
	mu sync.Mutex
}

func NewRtmpStream() *RtmpStream {
	ret := &RtmpStream{
		streams: cmap.New(),
	}
	go ret.CheckAlive()
	return ret
}

func (rs *RtmpStream) HandleReader(r av.ReadCloser) {
	info := r.Info()

	rs.mu.Lock()
	var s *Stream
	item, ok := rs.streams.Get(info.Key)
	if !ok {
		s = NewStream()
		rs.streams.Set(info.Key, s)
	} else {
		s = item.(*Stream)
		if s == nil {
			s = NewStream()
			rs.streams.Set(info.Key, s)
		}
	}
	gen, old, closing := s.attachReader(r)
	rs.mu.Unlock()

	// Stop the previous publisher's read loop. It can no longer deliver
	// packets because its generation is stale, and closing the socket makes
	// the blocked Read return immediately.
	if old != nil {
		glog.Infof("[%v] publisher replaced, stopping old reader", old.Info())
		old.Close(ErrPublisherReplaced)
	}
	for _, w := range closing {
		glog.Infof("[%v] closed: cannot migrate to new publisher", w.Info())
		w.Close(ErrPublisherReplaced)
	}

	go s.transStart(gen, r)
}

func (rs *RtmpStream) HandleWriter(w av.WriteCloser) {
	info := w.Info()

	rs.mu.Lock()
	var s *Stream
	item, ok := rs.streams.Get(info.Key)
	if !ok {
		s = NewStream()
		rs.streams.Set(info.Key, s)
	} else {
		s = item.(*Stream)
		if s == nil {
			s = NewStream()
			rs.streams.Set(info.Key, s)
		}
	}
	rs.mu.Unlock()

	// Attach (and prime) outside the registry lock: a slow writer must not
	// block registration of other streams.
	s.AddWriter(w)
}

func (rs *RtmpStream) GetStreams() cmap.ConcurrentMap {
	return rs.streams
}

// CheckAlive periodically drops streams whose publisher and viewers are all
// gone, and closes sockets that stopped making progress.
func (rs *RtmpStream) CheckAlive() {
	for {
		<-time.After(5 * time.Second)
		for item := range rs.streams.IterBuffered() {
			s, ok := item.Val.(*Stream)
			if !ok || s == nil {
				continue
			}
			if s.CheckAlive() != 0 {
				continue
			}
			// Re-check under the registry lock: a publisher may have attached
			// between the liveness check and the removal.
			rs.mu.Lock()
			cur, exists := rs.streams.Get(item.Key)
			if exists && cur == s && s.isDead() {
				rs.streams.Remove(item.Key)
				glog.Infof("stream [%v] is dead and removed", item.Key)
			}
			rs.mu.Unlock()
		}
	}
}

// Stream is one named media stream. It owns a cache of the packets a new
// viewer needs to start decoding and the set of writers currently attached.
type Stream struct {
	mu    sync.Mutex
	cache *cache.Cache
	r     av.ReadCloser
	// ws holds the attached viewers, guarded by mu. Internal iteration never
	// holds the lock while touching a writer's socket: writers only enqueue.
	ws map[string]*PackWriterCloser
	// gen identifies the current reader. Packets read by a transport loop of
	// an older generation are discarded.
	gen uint64
}

// PackWriterCloser wraps a writer attached to a stream. init records whether
// the writer has already received the cached metadata/sequence headers/GOP of
// the current publisher. It is only touched while holding Stream.mu.
type PackWriterCloser struct {
	init bool
	w    av.WriteCloser
}

func (p *PackWriterCloser) GetWriter() av.WriteCloser {
	return p.w
}

// reset prepares a viewer for a new publisher: forget the initialisation state
// so the next packet re-primes it from the new cache, discard any packets of
// the previous publisher still queued for it and rebase its timestamps.
func (p *PackWriterCloser) reset(generation uint64) {
	p.init = false
	if p.w == nil {
		return
	}
	if q, ok := p.w.(queueResetter); ok {
		q.ResetQueue(generation)
	}
	p.w.CalcBaseTimestamp()
}

func NewStream() *Stream {
	return &Stream{
		cache: cache.NewCache(),
		ws:    make(map[string]*PackWriterCloser),
	}
}

func (s *Stream) ID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.r != nil {
		return s.r.Info().UID
	}
	return EmptyID
}

func (s *Stream) GetReader() av.ReadCloser {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.r
}

// GetWs returns a snapshot of the attached viewers keyed by UID. The snapshot
// is taken under the stream lock so callers (e.g. the /streams handler) never
// observe a torn set.
func (s *Stream) GetWs() map[string]*PackWriterCloser {
	s.mu.Lock()
	defer s.mu.Unlock()
	ret := make(map[string]*PackWriterCloser, len(s.ws))
	for k, v := range s.ws {
		ret[k] = v
	}
	return ret
}

// attachReader installs r as the stream's publisher and returns its
// generation, the previous reader, and the writers that cannot migrate to the
// new publisher and must therefore be closed.
//
// The cache and every migratable viewer are reset so that packets from the
// previous publisher cannot leak into the new one. A writer that does not
// implement queueResetter carries per-publisher state (e.g. an open DVR file)
// and is torn down instead.
func (s *Stream) attachReader(r av.ReadCloser) (gen uint64, old av.ReadCloser, closing []av.WriteCloser) {
	s.mu.Lock()
	defer s.mu.Unlock()

	old = s.r
	s.gen++
	gen = s.gen
	s.r = r
	s.cache.Reset()

	for key, pw := range s.ws {
		if pw == nil || pw.w == nil {
			delete(s.ws, key)
			continue
		}
		if !isMigratable(pw.w) {
			delete(s.ws, key)
			closing = append(closing, pw.w)
			continue
		}
		pw.reset(gen)
	}
	return gen, old, closing
}

// isMigratable reports whether a writer can follow the stream across a
// publisher switch instead of being closed.
func isMigratable(w av.WriteCloser) bool {
	_, ok := w.(queueResetter)
	return ok
}

// AddReader is kept for compatibility; it installs the reader and starts its
// transport loop.
func (s *Stream) AddReader(r av.ReadCloser) {
	gen, old, closing := s.attachReader(r)
	if old != nil {
		old.Close(ErrPublisherReplaced)
	}
	for _, w := range closing {
		glog.Infof("[%v] closed: cannot migrate to new publisher", w.Info())
		w.Close(ErrPublisherReplaced)
	}
	go s.transStart(gen, r)
}

// AddWriter attaches a viewer and primes it from the cache so it can start
// decoding immediately. Priming happens after the caller released the registry
// lock, so a slow writer never blocks stream registration.
func (s *Stream) AddWriter(w av.WriteCloser) {
	if w == nil {
		return
	}
	uid := w.Info().UID
	pw := &PackWriterCloser{w: w}

	s.mu.Lock()
	s.ws[uid] = pw
	s.mu.Unlock()

	s.primeWriter(uid, pw)
}

// primeWriter sends the cached metadata/sequence headers/GOP to a just-attached
// viewer if a publisher has already produced them. If nothing is cached yet the
// next dispatched packet primes the viewer instead.
func (s *Stream) primeWriter(uid string, pw *PackWriterCloser) {
	s.mu.Lock()
	if cur, ok := s.ws[uid]; !ok || cur != pw || pw.init || s.r == nil {
		s.mu.Unlock()
		return
	}
	err := s.cache.Send(pw.w)
	if err == nil {
		pw.init = true
	}
	s.mu.Unlock()

	if err != nil {
		s.mu.Lock()
		if cur, ok := s.ws[uid]; ok && cur == pw {
			delete(s.ws, uid)
		}
		s.mu.Unlock()
		glog.Errorf("[%v] send cached packets to new viewer error: %v", pw.w.Info(), err)
		pw.w.Close(err)
	}
}

func (s *Stream) transStart(gen uint64, r av.ReadCloser) {
	defer func() {
		if rec := recover(); rec != nil {
			glog.Errorln("rtmp transport panic: ", rec)
		}
		s.onTransportStop(gen, r)
	}()

	var p av.Packet
	for {
		if err := r.Read(&p); err != nil {
			glog.Infof("[%v] Transport stop: %v", r.Info(), err)
			return
		}
		if !s.dispatch(gen, r, p) {
			return
		}
	}
}

// dispatch stores p in the cache and fans it out to every viewer. It returns
// false when this transport loop has been superseded by a new publisher.
func (s *Stream) dispatch(gen uint64, r av.ReadCloser, p av.Packet) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.gen != gen || s.r != r {
		return false
	}

	s.cache.Write(p)
	// Tag the packet with the publisher generation so migrated viewers can
	// reject anything still in flight from the previous publisher.
	p.Generation = gen

	for key, pw := range s.ws {
		if pw == nil || pw.w == nil {
			delete(s.ws, key)
			continue
		}
		var err error
		if !pw.init {
			// First packet for this viewer (or first after a publisher
			// switch): replay everything it needs to start decoding.
			err = s.cache.Send(pw.w)
			if err == nil {
				pw.init = true
			}
		} else {
			err = pw.w.Write(p)
		}
		if err != nil {
			glog.Errorf("[%v] write packet error: %v, remove", pw.w.Info(), err)
			delete(s.ws, key)
			go pw.w.Close(err)
		}
	}
	return true
}

// onTransportStop runs when the read loop of generation gen exits.
//
// If gen is already stale a new publisher has taken over the stream name: the
// viewers belong to the new publisher and must migrate, not be closed. Only
// when the exiting loop is still the current generation does the publisher
// really end. Persistent writers (RTMP players) stay attached and are re-primed
// by the next publisher; request-scoped writers (HTTP-FLV responses, internal
// pulls) are given publisherGrace to be migrated, then closed so their
// connections converge.
func (s *Stream) onTransportStop(gen uint64, r av.ReadCloser) {
	s.mu.Lock()

	if s.gen != gen {
		// Superseded: leave the viewers and the new publisher untouched.
		s.mu.Unlock()
		if r != nil {
			r.Close(ErrPublisherReplaced)
		}
		return
	}

	if s.r == r {
		s.r = nil
	}
	for _, pw := range s.ws {
		// Force a fresh prime when the next publisher arrives.
		pw.init = false
	}
	s.mu.Unlock()

	// Make sure the underlying socket is released even if Read failed for a
	// reason other than a close.
	if r != nil {
		r.Close(ErrStreamClosed)
	}
	s.scheduleIntervalReap(gen)
}

// scheduleIntervalReap closes request-scoped viewers if no publisher took over
// the stream within publisherGrace. It is a no-op when the stream is already
// gone or superseded.
func (s *Stream) scheduleIntervalReap(gen uint64) {
	time.AfterFunc(publisherGrace, func() {
		s.mu.Lock()
		if s.gen != gen || s.r != nil {
			s.mu.Unlock()
			return
		}
		var closing []av.WriteCloser
		for key, pw := range s.ws {
			if pw == nil || pw.w == nil {
				delete(s.ws, key)
				continue
			}
			// Only request-scoped viewers need to be reaped; persistent RTMP
			// players stay subscribed for the next publisher.
			if pw.w.Info().IsInterval() {
				delete(s.ws, key)
				closing = append(closing, pw.w)
			}
		}
		s.mu.Unlock()

		for _, w := range closing {
			glog.Infof("[%v] player closed: publisher did not return", w.Info())
			w.Close(ErrStreamClosed)
		}
	})
}

func (s *Stream) isDead() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.r == nil && len(s.ws) == 0
}

// CheckAlive closes publishers and viewers that stopped making progress and
// returns the number of connections that are still live.
//
// A timed-out publisher is only closed here; its read loop then exits and
// performs the single authoritative teardown in onTransportStop, so the
// timeout path and the disconnect path can never race each other into a
// double close.
func (s *Stream) CheckAlive() (n int) {
	s.mu.Lock()

	var readDead av.ReadCloser
	if s.r != nil && !s.r.Alive() {
		readDead = s.r
	}

	var writeDead []av.WriteCloser
	for key, pw := range s.ws {
		if pw == nil || pw.w == nil {
			delete(s.ws, key)
			continue
		}
		if !pw.w.Alive() {
			delete(s.ws, key)
			writeDead = append(writeDead, pw.w)
		}
	}

	n = len(s.ws)
	if s.r != nil && s.r.Alive() {
		n++
	}
	s.mu.Unlock()

	if readDead != nil {
		glog.Infof("[%v] publisher read timeout, closing", readDead.Info())
		readDead.Close(ErrReadTimeout)
	}
	for _, w := range writeDead {
		glog.Infof("[%v] player write timeout, closing", w.Info())
		w.Close(ErrWriteTimeout)
	}
	return n
}
