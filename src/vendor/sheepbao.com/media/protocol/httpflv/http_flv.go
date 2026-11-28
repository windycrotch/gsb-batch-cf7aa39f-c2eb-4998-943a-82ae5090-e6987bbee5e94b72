package httpflv

import (
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"sheepbao.com/glog"
	"sheepbao.com/media/av"
	"sheepbao.com/media/protocol/amf"
	"sheepbao.com/media/protocol/rtmp"
	"sheepbao.com/media/utils/pio"
	"sheepbao.com/media/utils/pktqueue"
	"sheepbao.com/media/utils/uid"
)

type Server struct {
	handler av.Handler
}

type stream struct {
	Key string `json:"key"`
	Id  string `json:"id"`
}

type streams struct {
	Publishers []stream `json:"publishers"`
	Players    []stream `json:"players"`
}

func NewServer(h av.Handler) *Server {
	return &Server{
		handler: h,
	}
}

func (self *Server) Serve(l net.Listener) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		self.handleConn(w, r)
	})
	mux.HandleFunc("/streams", func(w http.ResponseWriter, r *http.Request) {
		self.getStream(w, r)
	})
	http.Serve(l, mux)
	return nil
}

func (s *Server) getStream(w http.ResponseWriter, r *http.Request) {
	rtmpStream := s.handler.(*rtmp.RtmpStream)
	if rtmpStream == nil {
		return
	}
	msgs := new(streams)
	for item := range rtmpStream.GetStreams().IterBuffered() {
		if st, ok := item.Val.(*rtmp.Stream); ok {
			if reader := st.GetReader(); reader != nil {
				msg := stream{item.Key, reader.Info().UID}
				msgs.Publishers = append(msgs.Publishers, msg)
			}
		}
	}

	for item := range rtmpStream.GetStreams().IterBuffered() {
		st, ok := item.Val.(*rtmp.Stream)
		if !ok || st == nil {
			continue
		}
		for _, pw := range st.GetWs() {
			if pw == nil {
				continue
			}
			if w := pw.GetWriter(); w != nil {
				msg := stream{item.Key, w.Info().UID}
				msgs.Players = append(msgs.Players, msg)
			}
		}
	}
	resp, _ := json.Marshal(msgs)
	w.Header().Set("Content-Type", "application/json")
	w.Write(resp)

}

func (self *Server) handleConn(w http.ResponseWriter, r *http.Request) {
	defer func() {
		if r := recover(); r != nil {
			glog.Errorln("http flv handleConn panic: ", r)
		}
	}()

	url := r.URL.String()
	u := r.URL.Path
	if pos := strings.LastIndex(u, "."); pos < 0 || u[pos:] != ".flv" {
		http.Error(w, "invalid path", http.StatusBadRequest)
		return
	}
	path := strings.TrimSuffix(strings.TrimLeft(u, "/"), ".flv")
	paths := strings.SplitN(path, "/", 2)
	glog.Infoln("url:", u, "path:", path, "paths:", paths)

	if len(paths) != 2 {
		http.Error(w, "invalid path", http.StatusBadRequest)
		return
	}

	w.Header().Set("Access-Control-Allow-Origin", "*")
	writer := NewFLVWriter(paths[0], paths[1], url, w)

	self.handler.HandleWriter(writer)
	writer.Wait()
}

const (
	headerLen   = 11
	maxQueueNum = 1024
)

type FLVWriter struct {
	Uid string
	av.RWBaser
	app, title, url string
	buf             []byte
	closedChan      chan struct{}
	closeOnce       sync.Once
	ctx             http.ResponseWriter
	flusher         http.Flusher
	packetQueue     *pktqueue.Queue

	mu     sync.Mutex
	minGen uint64
}

func NewFLVWriter(app, title, url string, ctx http.ResponseWriter) *FLVWriter {
	ret := &FLVWriter{
		Uid:         uid.NEWID(),
		app:         app,
		title:       title,
		url:         url,
		ctx:         ctx,
		RWBaser:     av.NewRWBaser(time.Second * 10),
		closedChan:  make(chan struct{}),
		buf:         make([]byte, headerLen),
		packetQueue: pktqueue.New(maxQueueNum),
	}
	if f, ok := ctx.(http.Flusher); ok {
		ret.flusher = f
	}

	ret.ctx.Write([]byte{0x46, 0x4c, 0x56, 0x01, 0x05, 0x00, 0x00, 0x00, 0x09})
	pio.PutI32BE(ret.buf[:4], 0)
	ret.ctx.Write(ret.buf[:4])
	// Send the FLV header immediately so the player starts parsing right away
	// instead of waiting for the response buffer to fill.
	ret.flush()
	go ret.sendLoop()
	return ret
}

func (self *FLVWriter) flush() {
	if self.flusher != nil {
		self.flusher.Flush()
	}
}

// Write enqueues p without blocking. When the viewer cannot keep up the queue
// sheds the oldest expendable packets but always keeps metadata, the sequence
// headers and a key frame so the viewer can still start decoding.
func (self *FLVWriter) Write(p av.Packet) error {
	return self.packetQueue.Push(p)
}

// ResetQueue discards packets buffered for the previous publisher and makes
// sure none of its residual packets can be sent afterwards.
func (self *FLVWriter) ResetQueue(generation uint64) {
	self.packetQueue.Reset()
	if generation != 0 {
		self.mu.Lock()
		if generation > self.minGen {
			self.minGen = generation
		}
		self.mu.Unlock()
		self.packetQueue.DropPacketsBeforeGeneration(generation)
	}
	// A migrated viewer is a new consumer for FLV framing: rebase timestamps
	// already handled by CalcBaseTimestamp in the stream.
}

func (self *FLVWriter) sendLoop() {
	if err := self.SendPacket(); err != nil {
		glog.Errorln("SendPacket error:", err)
	}
}

// SendPacket drains the queue and writes FLV tags until the queue is closed.
func (self *FLVWriter) SendPacket() error {
	for {
		p, err := self.packetQueue.Pop()
		if err != nil {
			return nil
		}
		self.mu.Lock()
		minGen := self.minGen
		self.mu.Unlock()
		if p.Generation != 0 && p.Generation < minGen {
			// Residual packet of a publisher this viewer was migrated away
			// from: never write it to the new stream.
			continue
		}
		self.RWBaser.SetPreTime()
		h := self.buf[:headerLen]
		typeID := av.TAG_VIDEO
		if !p.IsVideo {
			if p.IsMetadata {
				typeID = av.TAG_SCRIPTDATAAMF0
				reformed, rerr := amf.MetaDataReform(p.Data, amf.DEL)
				if rerr != nil {
					// A malformed metadata tag must not kill the whole viewer:
					// skip it and keep delivering frames.
					glog.Errorf("[%v] skip malformed metadata: %v", self.Info(), rerr)
					continue
				}
				p.Data = reformed
			} else {
				typeID = av.TAG_AUDIO
			}
		}
		dataLen := len(p.Data)
		timestamp := p.TimeStamp
		timestamp += self.BaseTimeStamp()
		self.RWBaser.RecTimeStamp(timestamp, uint32(typeID))

		preDataLen := dataLen + headerLen
		timestampbase := timestamp & 0xffffff
		timestampExt := timestamp >> 24 & 0xff

		pio.PutU8(h[0:1], uint8(typeID))
		pio.PutI24BE(h[1:4], int32(dataLen))
		pio.PutI24BE(h[4:7], int32(timestampbase))
		pio.PutU8(h[7:8], uint8(timestampExt))

		if _, err := self.ctx.Write(h); err != nil {
			self.Close(err)
			return err
		}
		if _, err := self.ctx.Write(p.Data); err != nil {
			self.Close(err)
			return err
		}
		pio.PutI32BE(h[:4], int32(preDataLen))
		if _, err := self.ctx.Write(h[:4]); err != nil {
			self.Close(err)
			return err
		}
		self.flush()
	}
}

func (self *FLVWriter) Wait() {
	<-self.closedChan
}

// Close is idempotent and safe to call concurrently from the sending loop, the
// liveness checker and stream teardown.
func (self *FLVWriter) Close(err error) {
	self.closeOnce.Do(func() {
		glog.Infoln("http flv closed")
		self.packetQueue.Close()
		// Unblock the waiting HTTP handler.
		close(self.closedChan)
	})
}

func (self *FLVWriter) Info() (ret av.Info) {
	ret.UID = self.Uid
	ret.Type = "http-flv"
	ret.URL = self.url
	ret.Key = self.app + "/" + self.title
	ret.Inter = true
	return
}
