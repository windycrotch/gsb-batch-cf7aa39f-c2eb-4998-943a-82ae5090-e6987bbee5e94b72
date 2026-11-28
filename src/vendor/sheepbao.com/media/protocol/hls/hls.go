package hls

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"sheepbao.com/glog"
	"sheepbao.com/media/av"
	"sheepbao.com/media/container/flv"
	"sheepbao.com/media/container/ts"
	"sheepbao.com/media/parser"
	"sheepbao.com/media/utils/cmap"
	"sheepbao.com/media/utils/pktqueue"
	"sheepbao.com/media/utils/uid"
)

const (
	duration = 3000
)

var (
	ErrNoPublisher         = errors.New("No publisher")
	ErrInvalidReq          = errors.New("invalid req url path")
	ErrNoSupportVideoCodec = errors.New("no support video codec")
	ErrNoSupportAudioCodec = errors.New("no support audio codec")
	ErrSourceIdle          = errors.New("hls source idle")
)

var crossdomainxml = []byte(`<?xml version="1.0" ?>
<cross-domain-policy>
	<allow-access-from domain="*" />
	<allow-http-request-headers-from domain="*" headers="*"/>
</cross-domain-policy>`)

type Server struct {
	l     net.Listener
	conns cmap.ConcurrentMap
	mu    sync.Mutex
}

func NewServer() *Server {
	ret := &Server{
		conns: cmap.New(),
	}
	go ret.checkStop()
	return ret
}

func (self *Server) Serve(l net.Listener) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		self.handle(w, r)
	})
	self.l = l
	http.Serve(l, mux)
	return nil
}

func (self *Server) GetWriter(info av.Info) av.WriteCloser {
	self.mu.Lock()
	defer self.mu.Unlock()

	v, ok := self.conns.Get(info.Key)
	if ok {
		if s, ok := v.(*Source); ok && s != nil && !s.IsClosed() {
			return s
		}
	}
	info.UID = uid.NEWID()
	info.Inter = false
	info.Type = "hls"
	glog.Infoln("new hls source: ", info)
	s := NewSource(info)
	self.conns.Set(info.Key, s)
	return s
}

func (self *Server) getConn(key string) *Source {
	v, ok := self.conns.Get(key)
	if !ok {
		return nil
	}
	return v.(*Source)
}

func (self *Server) checkStop() {
	for {
		<-time.After(5 * time.Second)
		self.mu.Lock()
		for item := range self.conns.IterBuffered() {
			v, ok := item.Val.(*Source)
			if !ok || v == nil {
				self.conns.Remove(item.Key)
				continue
			}
			if !v.Alive() || v.IsClosed() {
				glog.Infoln("check stop and remove: ", v.Info())
				self.conns.Remove(item.Key)
				v.Close(ErrSourceIdle)
			}
		}
		self.mu.Unlock()
	}
}

func (self *Server) handle(w http.ResponseWriter, r *http.Request) {
	if path.Base(r.URL.Path) == "crossdomain.xml" {
		w.Header().Set("Content-Type", "application/xml")
		w.Write(crossdomainxml)
		return
	}
	switch path.Ext(r.URL.Path) {
	case ".m3u8":
		key, err := self.parseM3u8(r.URL.Path)
		if err != nil {
			glog.Errorln("parse url error: ", key)
			http.Error(w, ErrNoPublisher.Error(), http.StatusForbidden)
			return
		}
		conn := self.getConn(key)
		if conn == nil {
			glog.Errorln("can't get conn: ", key)
			http.Error(w, ErrNoPublisher.Error(), http.StatusForbidden)
			return
		}
		tsCache := conn.GetCacheInc()
		body, err := tsCache.GenM3U8PlayList()
		if err != nil {
			glog.Errorln("GenM3U8PlayList error: ", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Content-Type", "application/x-mpegURL")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.Write(body)
	case ".ts":
		key, _ := self.parseTs(r.URL.Path)
		conn := self.getConn(key)
		if conn == nil {
			http.Error(w, ErrNoPublisher.Error(), http.StatusForbidden)
			return
		}
		tsCache := conn.GetCacheInc()
		item, err := tsCache.GetItem(r.URL.Path)
		if err != nil {
			glog.Errorln("GetItem error: ", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Content-Type", "video/mp2ts")
		w.Header().Set("Content-Length", strconv.Itoa(len(item.Data)))
		w.Write(item.Data)
	}
}

func (self *Server) parseM3u8(pathstr string) (key string, err error) {
	pathstr = strings.TrimLeft(pathstr, "/")
	paths := strings.SplitN(pathstr, ".", 2)
	key = paths[0]
	if paths[1] != "m3u8" {
		err = errors.New("wrong url")
		return
	}
	return
}

func (self *Server) parseTs(pathstr string) (key string, err error) {
	pathstr = strings.TrimLeft(pathstr, "/")
	paths := strings.SplitN(pathstr, "/", 3)
	if len(paths) != 3 {
		err = fmt.Errorf("invalid path=%s", pathstr)
		return
	}
	key = paths[0] + "/" + paths[1]

	return
}

const (
	videoHZ      = 90000
	aacSampleLen = 1024
	maxQueueNum  = 512

	h264_default_hz uint64 = 90
)

type Source struct {
	av.RWBaser
	seq         int
	info        av.Info
	bwriter     *bytes.Buffer
	btswriter   *bytes.Buffer
	demuxer     *flv.Demuxer
	muxer       *ts.Muxer
	pts, dts    uint64
	stat        *status
	align       *align
	cache       *audioCache
	tsCache     *TSCacheItem
	tsparser    *parser.CodecParser
	packetQueue *pktqueue.Queue

	mu        sync.Mutex
	closed    bool
	needReset bool
	minGen    uint64
	closeOnce sync.Once
}

func NewSource(info av.Info) *Source {
	s := &Source{
		info:        info,
		align:       &align{},
		stat:        newStatus(),
		RWBaser:     av.NewRWBaser(time.Second * 10),
		cache:       newAudioCache(),
		demuxer:     flv.NewDemuxer(),
		muxer:       ts.NewMuxer(),
		tsCache:     NewTSCacheItem(info.Key),
		tsparser:    parser.NewCodecParser(),
		bwriter:     bytes.NewBuffer(make([]byte, 100*1024)),
		packetQueue: pktqueue.New(maxQueueNum),
	}
	go func() {
		if err := s.SendPacket(); err != nil {
			glog.Errorln("send packet error: ", err)
			s.Close(err)
		}
	}()
	return s
}

func (self *Source) GetCacheInc() *TSCacheItem {
	return self.tsCache
}

// Write enqueues p without blocking. When the segmenter falls behind the queue
// sheds the oldest expendable packets but always keeps the sequence headers and
// a key frame, so the next segment can still start on a decodable boundary.
func (self *Source) Write(p av.Packet) error {
	self.SetPreTime()
	return self.packetQueue.Push(p)
}

// ResetQueue discards packets buffered for the previous publisher and asks the
// segmenter to discard state derived from it. The reset itself is applied by
// the sending loop before it handles the first packet of the new publisher, so
// no segmenter state is mutated concurrently with segmenting.
func (self *Source) ResetQueue(generation uint64) {
	self.packetQueue.Reset()
	if generation != 0 {
		self.mu.Lock()
		if generation > self.minGen {
			self.minGen = generation
		}
		self.mu.Unlock()
		self.packetQueue.DropPacketsBeforeGeneration(generation)
	}
	self.mu.Lock()
	self.needReset = true
	self.mu.Unlock()
}

func (self *Source) applyPendingReset() bool {
	self.mu.Lock()
	need := self.needReset
	self.needReset = false
	self.mu.Unlock()
	if !need {
		return false
	}
	self.bwriter = bytes.NewBuffer(make([]byte, 100*1024))
	self.btswriter = nil
	self.seq = 0
	self.pts = 0
	self.dts = 0
	self.stat = newStatus()
	self.align = &align{}
	self.cache = newAudioCache()
	self.demuxer = flv.NewDemuxer()
	self.muxer = ts.NewMuxer()
	self.tsparser = parser.NewCodecParser()
	return true
}

func (self *Source) SendPacket() error {
	defer func() {
		glog.Infof("[%v] hls sender stop", self.info)
		if r := recover(); r != nil {
			glog.Errorln("hls SendPacket panic: ", r)
		}
	}()
	glog.Infof("[%v] hls sender start", self.info)
	for {
		p, err := self.packetQueue.Pop()
		if err != nil {
			return nil
		}
		// A publisher switch is applied before any of the new publisher's
		// packets are segmented.
		self.applyPendingReset()
		if p.IsMetadata {
			continue
		}
		self.mu.Lock()
		minGen := self.minGen
		self.mu.Unlock()
		if p.Generation != 0 && p.Generation < minGen {
			// Residual packet of a publisher that was replaced.
			continue
		}

		err = self.demuxer.Demux(&p)
		if err == flv.ErrAvcEndSEQ {
			glog.Errorln(err)
			continue
		} else if err != nil {
			// One malformed packet must not stall segmenting for good.
			glog.Errorln(err)
			continue
		}
		compositionTime, isSeq, err := self.parse(&p)
		if err != nil {
			glog.Errorln(err)
		}
		if err != nil || isSeq {
			continue
		}
		if self.btswriter != nil {
			self.stat.update(p.IsVideo, p.TimeStamp)
			self.calcPtsDts(p.IsVideo, p.TimeStamp, uint32(compositionTime))
			self.tsMux(&p)
		}
	}
}

func (self *Source) Info() (ret av.Info) {
	ret = self.info
	return
}

// Close is idempotent and safe to call concurrently.
func (self *Source) Close(err error) {
	self.closeOnce.Do(func() {
		glog.Infoln("hls source closed: ", self.Info())
		self.mu.Lock()
		self.closed = true
		self.mu.Unlock()
		self.packetQueue.Close()
	})
}

// IsClosed reports whether the source has been closed.
func (self *Source) IsClosed() bool {
	self.mu.Lock()
	defer self.mu.Unlock()
	return self.closed
}

func (self *Source) cut() {
	newf := true
	if self.btswriter == nil {
		self.btswriter = bytes.NewBuffer(nil)
	} else if self.btswriter != nil && self.stat.durationMs() >= duration {
		self.flushAudio()

		self.seq++
		filename := fmt.Sprintf("/%s/%d.ts", self.info.Key, time.Now().Unix())
		item := NewTSItem(filename, int(self.stat.durationMs()), self.seq, self.btswriter.Bytes())
		self.tsCache.SetItem(filename, item)

		self.btswriter.Reset()
		self.stat.resetAndNew()
	} else {
		newf = false
	}
	if newf {
		self.btswriter.Write(self.muxer.PAT())
		self.btswriter.Write(self.muxer.PMT(av.SOUND_AAC, true))
	}
}

func (self *Source) parse(p *av.Packet) (int32, bool, error) {
	var compositionTime int32
	var ah av.AudioPacketHeader
	var vh av.VideoPacketHeader
	if p.IsVideo {
		vh = p.Header.(av.VideoPacketHeader)
		if vh.CodecID() != av.VIDEO_H264 {
			return compositionTime, false, ErrNoSupportVideoCodec
		}
		compositionTime = vh.CompositionTime()
		if vh.IsKeyFrame() && vh.IsSeq() {
			return compositionTime, true, self.tsparser.Parse(p, self.bwriter)
		}
	} else {
		ah = p.Header.(av.AudioPacketHeader)
		if ah.SoundFormat() != av.SOUND_AAC {
			return compositionTime, false, ErrNoSupportAudioCodec
		}
		if ah.AACPacketType() == av.AAC_SEQHDR {
			return compositionTime, true, self.tsparser.Parse(p, self.bwriter)
		}
	}
	self.bwriter.Reset()
	if err := self.tsparser.Parse(p, self.bwriter); err != nil {
		return compositionTime, false, err
	}
	p.Data = self.bwriter.Bytes()

	if p.IsVideo && vh.IsKeyFrame() {
		self.cut()
	}
	return compositionTime, false, nil
}

func (self *Source) calcPtsDts(isVideo bool, ts, compositionTs uint32) {
	self.dts = uint64(ts) * h264_default_hz
	if isVideo {
		self.pts = self.dts + uint64(compositionTs)*h264_default_hz
	} else {
		sampleRate, _ := self.tsparser.SampleRate()
		self.align.align(&self.dts, uint32(videoHZ*aacSampleLen/sampleRate))
		self.pts = self.dts
	}
}
func (self *Source) flushAudio() error {
	return self.muxAudio(1)
}

func (self *Source) muxAudio(limit byte) error {
	if self.cache.CacheNum() < limit {
		return nil
	}
	var p av.Packet
	_, pts, buf := self.cache.GetFrame()
	p.Data = buf
	p.TimeStamp = uint32(pts / h264_default_hz)
	return self.muxer.Mux(&p, self.btswriter)
}

func (self *Source) tsMux(p *av.Packet) error {
	if p.IsVideo {
		return self.muxer.Mux(p, self.btswriter)
	} else {
		self.cache.Cache(p.Data, self.pts)
		return self.muxAudio(cache_max_frames)
	}
}
