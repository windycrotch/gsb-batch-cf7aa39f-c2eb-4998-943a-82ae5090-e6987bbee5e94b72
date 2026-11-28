package rtmp

import (
	"net"
	"sync"
	"time"

	"sheepbao.com/media/av"
	"sheepbao.com/media/container/flv"
	"sheepbao.com/media/protocol/rtmp/core"
	"sheepbao.com/media/utils/pktqueue"
	"sheepbao.com/media/utils/uid"

	"net/url"

	"strings"

	"flag"

	"sheepbao.com/glog"
)

const (
	maxQueueNum = 1024
)

var (
	readTimeout  = flag.Int("readTimeout", 10, "read time out")
	writeTimeout = flag.Int("writeTimeout", 10, "write time out")
)

type Client struct {
	handler av.Handler
	getter  av.GetWriter
}

func NewRtmpClient(h av.Handler, getter av.GetWriter) *Client {
	return &Client{
		handler: h,
		getter:  getter,
	}
}

func (self *Client) Dial(url string, method string) error {
	connClient := core.NewConnClient()
	if err := connClient.Start(url, method); err != nil {
		return err
	}
	if method == av.PUBLISH {
		writer := NewVirWriter(connClient)
		self.handler.HandleWriter(writer)
	} else if method == av.PLAY {
		reader := NewVirReader(connClient)
		self.handler.HandleReader(reader)
		if self.getter != nil {
			writer := self.getter.GetWriter(reader.Info())
			self.handler.HandleWriter(writer)
		}
	}
	return nil
}

func (self *Client) GetHandle() av.Handler {
	return self.handler
}

type Server struct {
	handler av.Handler
	getters []av.GetWriter
}

func NewRtmpServer(h av.Handler, getters []av.GetWriter) *Server {
	return &Server{
		handler: h,
		getters: getters,
	}
}

func (self *Server) Serve(listener net.Listener) (err error) {
	defer func() {
		if r := recover(); r != nil {
			glog.Errorln("rtmp serve panic: ", r)
		}
	}()

	for {
		var netconn net.Conn
		netconn, err = listener.Accept()
		if err != nil {
			return
		}
		conn := core.NewConn(netconn, 4*1024)
		glog.Infoln("new client, connect remote:", conn.RemoteAddr().String(),
			"local:", conn.LocalAddr().String())
		go self.handleConn(conn)
	}
}

func (self *Server) handleConn(conn *core.Conn) error {
	if err := conn.HandshakeServer(); err != nil {
		conn.Close()
		glog.Errorln("handleConn HandshakeServer err:", err)
		return err
	}
	connServer := core.NewConnServer(conn)

	if err := connServer.ReadMsg(); err != nil {
		conn.Close()
		glog.Errorln("handleConn read msg err:", err)
		return err
	}
	if connServer.IsPublisher() {
		reader := NewVirReader(connServer)
		self.handler.HandleReader(reader)
		glog.Infof("new publisher: %+v", reader.Info())

		if len(self.getters) > 0 {
			for _, getter := range self.getters {
				writer := getter.GetWriter(reader.Info())
				if writer != nil {
					self.handler.HandleWriter(writer)
				}
			}
		}
	} else {
		writer := NewVirWriter(connServer)
		glog.Infof("new player: %+v", writer.Info())
		self.handler.HandleWriter(writer)
	}

	return nil
}

type GetInFo interface {
	GetInfo() (string, string, string)
}

type StreamReadWriteCloser interface {
	GetInFo
	Close(error)
	Write(core.ChunkStream) error
	Read(c *core.ChunkStream) error
}

type VirWriter struct {
	Uid string
	av.RWBaser
	conn        StreamReadWriteCloser
	packetQueue *pktqueue.Queue

	mu        sync.Mutex
	closed    bool
	minGen    uint64
	closeOnce sync.Once
}

func NewVirWriter(conn StreamReadWriteCloser) *VirWriter {
	ret := &VirWriter{
		Uid:         uid.NEWID(),
		conn:        conn,
		RWBaser:     av.NewRWBaser(time.Second * time.Duration(*writeTimeout)),
		packetQueue: pktqueue.New(maxQueueNum),
	}
	go ret.Check()
	go ret.sendLoop()
	return ret
}

func (self *VirWriter) Check() {
	var c core.ChunkStream
	for {
		if err := self.conn.Read(&c); err != nil {
			self.Close(err)
			return
		}
	}
}

// Write enqueues p without blocking. When the viewer cannot keep up the queue
// sheds the oldest expendable packets but always keeps metadata, the sequence
// headers and a key frame so the viewer can still start decoding.
func (self *VirWriter) Write(p av.Packet) error {
	return self.packetQueue.Push(p)
}

// ResetQueue discards packets buffered for the previous publisher and makes
// sure none of its residual packets can be sent afterwards.
func (self *VirWriter) ResetQueue(generation uint64) {
	self.packetQueue.Reset()
	if generation == 0 {
		return
	}
	self.mu.Lock()
	if generation > self.minGen {
		self.minGen = generation
	}
	self.mu.Unlock()
	self.packetQueue.DropPacketsBeforeGeneration(generation)
}

func (self *VirWriter) sendLoop() {
	for {
		p, err := self.packetQueue.Pop()
		if err != nil {
			return
		}
		if err := self.sendPacket(p); err != nil {
			glog.Errorf("[%v] send packet error: %v", self.Info(), err)
			self.Close(err)
			return
		}
	}
}

func (self *VirWriter) sendPacket(p av.Packet) error {
	self.mu.Lock()
	minGen := self.minGen
	self.mu.Unlock()
	if p.Generation != 0 && p.Generation < minGen {
		// Packet of a publisher this viewer has already been migrated away
		// from: never let it mix into the new stream.
		return nil
	}

	cs := core.ChunkStream{
		Data:     p.Data,
		Length:   uint32(len(p.Data)),
		StreamID: 1,
	}
	cs.Timestamp = p.TimeStamp
	cs.Timestamp += self.BaseTimeStamp()

	if p.IsVideo {
		cs.TypeID = av.TAG_VIDEO
	} else if p.IsMetadata {
		cs.TypeID = av.TAG_SCRIPTDATAAMF0
	} else {
		cs.TypeID = av.TAG_AUDIO
	}

	self.SetPreTime()
	self.RecTimeStamp(cs.Timestamp, cs.TypeID)
	return self.conn.Write(cs)
}

func (self *VirWriter) Info() (ret av.Info) {
	ret.UID = self.Uid
	ret.Type = "player"
	_, _, URL := self.conn.GetInfo()
	ret.URL = URL
	_url, err := url.Parse(URL)
	if err != nil {
		glog.Errorln(err)
	}
	ret.Key = strings.TrimLeft(_url.Path, "/")
	return
}

// Close is idempotent and safe to call concurrently from the reader, the
// liveness checker, the sending loop and stream teardown.
func (self *VirWriter) Close(err error) {
	if err == nil {
		err = ErrStreamClosed
	}
	self.closeOnce.Do(func() {
		self.mu.Lock()
		self.closed = true
		self.mu.Unlock()

		glog.Infoln("player ", self.Info(), "closed: "+err.Error())
		self.packetQueue.Close()
		self.conn.Close(err)
	})
}

func (self *VirWriter) isClosed() bool {
	self.mu.Lock()
	defer self.mu.Unlock()
	return self.closed
}

type VirReader struct {
	Uid string
	av.RWBaser
	demuxer   *flv.Demuxer
	conn      StreamReadWriteCloser
	closeOnce sync.Once
}

func NewVirReader(conn StreamReadWriteCloser) *VirReader {
	// A publisher is watched with the read timeout, not the write timeout: it
	// is the read side that must keep producing data.
	return &VirReader{
		Uid:     uid.NEWID(),
		conn:    conn,
		RWBaser: av.NewRWBaser(time.Second * time.Duration(*readTimeout)),
		demuxer: flv.NewDemuxer(),
	}
}

func (self *VirReader) Read(p *av.Packet) (err error) {
	defer func() {
		if r := recover(); r != nil {
			glog.Errorln("rtmp read packet panic: ", r)
		}
	}()

	self.SetPreTime()
	var cs core.ChunkStream
	for {
		err = self.conn.Read(&cs)
		if err != nil {
			return err
		}
		if cs.TypeID == av.TAG_AUDIO ||
			cs.TypeID == av.TAG_VIDEO ||
			cs.TypeID == av.TAG_SCRIPTDATAAMF0 ||
			cs.TypeID == av.TAG_SCRIPTDATAAMF3 {
			break
		}
	}

	p.IsAudio = cs.TypeID == av.TAG_AUDIO
	p.IsVideo = cs.TypeID == av.TAG_VIDEO
	p.IsMetadata = (cs.TypeID == av.TAG_SCRIPTDATAAMF0 || cs.TypeID == av.TAG_SCRIPTDATAAMF3)
	p.Data = cs.Data
	p.TimeStamp = cs.Timestamp
	self.demuxer.DemuxH(p)
	return err
}

func (self *VirReader) Info() (ret av.Info) {
	ret.UID = self.Uid
	ret.Type = "publisher"
	_, _, URL := self.conn.GetInfo()
	ret.URL = URL
	_url, err := url.Parse(URL)
	if err != nil {
		glog.Errorln(err)
	}
	ret.Key = strings.TrimLeft(_url.Path, "/")
	return
}

func (self *VirReader) Close(err error) {
	if err == nil {
		err = ErrStreamClosed
	}
	self.closeOnce.Do(func() {
		glog.Infoln("publisher ", self.Info(), "closed: "+err.Error())
		self.conn.Close(err)
	})
}
