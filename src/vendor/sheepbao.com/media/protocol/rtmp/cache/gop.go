package cache

import (
	"errors"

	"sheepbao.com/media/av"
)

var (
	maxGOPCap    int = 1024
	ErrGopTooBig     = errors.New("gop to big")
)

// array is a fixed-capacity slice of packets.
type array struct {
	packets []av.Packet
}

func newArray() *array {
	return &array{
		packets: make([]av.Packet, 0, maxGOPCap),
	}
}

func (self *array) reset() {
	self.packets = self.packets[:0]
}

func (self *array) write(packet av.Packet) error {
	if len(self.packets) >= maxGOPCap {
		return ErrGopTooBig
	}
	self.packets = append(self.packets, packet)
	return nil
}

func (self *array) send(w av.WriteCloser) error {
	for _, packet := range self.packets {
		if err := w.Write(packet); err != nil {
			return err
		}
	}
	return nil
}

// GopCache holds the last `count` groups of pictures, each starting at a
// decodable key frame. A viewer can be started from the oldest cached GOP so
// that it receives the configuration and key frame it needs without waiting
// for the next one.
type GopCache struct {
	count int
	start bool
	gops  []*array // oldest first, at most count entries
}

func NewGopCache(num int) *GopCache {
	if num < 1 {
		num = 1
	}
	return &GopCache{
		count: num,
		gops:  make([]*array, 0, num),
	}
}

// Write stores p. Inter frames that arrive before the first key frame are
// dropped: they are not decodable on their own.
func (self *GopCache) Write(p av.Packet) {
	if p.IsVideo && p.Header != nil {
		vh, ok := p.Header.(av.VideoPacketHeader)
		if ok && vh.IsKeyFrame() && !vh.IsSeq() {
			self.startNew()
		}
	}
	if !self.start || len(self.gops) == 0 {
		return
	}
	self.gops[len(self.gops)-1].write(p)
}

func (self *GopCache) startNew() {
	self.start = true
	g := newArray()
	if len(self.gops) >= self.count {
		// Drop the oldest GOP, then reuse its slot.
		copy(self.gops, self.gops[1:])
		self.gops[len(self.gops)-1] = g
		return
	}
	self.gops = append(self.gops, g)
}

func (self *GopCache) sendTo(w av.WriteCloser) error {
	for _, g := range self.gops {
		if err := g.send(w); err != nil {
			return err
		}
	}
	return nil
}

func (self *GopCache) Send(w av.WriteCloser) error {
	return self.sendTo(w)
}
