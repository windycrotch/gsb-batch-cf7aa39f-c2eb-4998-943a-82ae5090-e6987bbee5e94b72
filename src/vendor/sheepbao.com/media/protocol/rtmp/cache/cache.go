package cache

import (
	"sync"

	"sheepbao.com/media/av"
)

import "flag"

var (
	gopNum = flag.Int("gopNum", 1, "gop num")
)

// Cache keeps the packets a freshly attached viewer needs in order to start
// decoding: the latest metadata, the audio and video sequence headers and the
// most recent (decodable) GOP.
//
// All methods are safe for concurrent use. Callers normally serialize Write
// and Send through the owning stream, but the internal lock keeps the cache
// usable on its own as well.
type Cache struct {
	mu       sync.RWMutex
	gop      *GopCache
	videoSeq *SpecialCache
	audioSeq *SpecialCache
	metadata *SpecialCache
}

func NewCache() *Cache {
	return &Cache{
		gop:      NewGopCache(*gopNum),
		videoSeq: NewSpecialCache(),
		audioSeq: NewSpecialCache(),
		metadata: NewSpecialCache(),
	}
}

// Reset forgets every cached packet. It is used when the stream gets a new
// publisher: packets cached from the previous publisher must never be replayed
// to viewers of the new one.
func (self *Cache) Reset() {
	self.mu.Lock()
	self.gop = NewGopCache(*gopNum)
	self.videoSeq = NewSpecialCache()
	self.audioSeq = NewSpecialCache()
	self.metadata = NewSpecialCache()
	self.mu.Unlock()
}

func (self *Cache) Write(p av.Packet) {
	self.mu.Lock()
	defer self.mu.Unlock()

	if p.IsMetadata {
		self.metadata.Write(p)
		return
	}
	if !p.IsVideo {
		ah, ok := p.Header.(av.AudioPacketHeader)
		if !ok {
			return
		}
		if ah.SoundFormat() == av.SOUND_AAC && ah.AACPacketType() == av.AAC_SEQHDR {
			self.audioSeq.Write(p)
		}
		return
	}
	vh, ok := p.Header.(av.VideoPacketHeader)
	if !ok {
		return
	}
	if vh.IsSeq() {
		self.videoSeq.Write(p)
		return
	}
	self.gop.Write(p)
}

// Send writes the cached metadata, sequence headers and GOP to w in decoding
// order.
func (self *Cache) Send(w av.WriteCloser) error {
	self.mu.RLock()
	defer self.mu.RUnlock()

	if err := self.metadata.Send(w); err != nil {
		return err
	}
	if err := self.videoSeq.Send(w); err != nil {
		return err
	}
	if err := self.audioSeq.Send(w); err != nil {
		return err
	}
	return self.gop.Send(w)
}
