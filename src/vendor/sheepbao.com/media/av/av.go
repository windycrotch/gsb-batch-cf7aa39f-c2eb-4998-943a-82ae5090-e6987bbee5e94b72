package av

import "io"
import "fmt"

const (
	TAG_AUDIO          = 8
	TAG_VIDEO          = 9
	TAG_SCRIPTDATAAMF0 = 18
	TAG_SCRIPTDATAAMF3 = 0xf
)

const (
	MetadatAMF0  = 0x12
	MetadataAMF3 = 0xf
)

const (
	SOUND_MP3                   = 2
	SOUND_NELLYMOSER_16KHZ_MONO = 4
	SOUND_NELLYMOSER_8KHZ_MONO  = 5
	SOUND_NELLYMOSER            = 6
	SOUND_ALAW                  = 7
	SOUND_MULAW                 = 8
	SOUND_AAC                   = 10
	SOUND_SPEEX                 = 11

	SOUND_5_5Khz = 0
	SOUND_11Khz  = 1
	SOUND_22Khz  = 2
	SOUND_44Khz  = 3

	SOUND_8BIT  = 0
	SOUND_16BIT = 1

	SOUND_MONO   = 0
	SOUND_STEREO = 1

	AAC_SEQHDR = 0
	AAC_RAW    = 1
)

const (
	AVC_SEQHDR = 0
	AVC_NALU   = 1
	AVC_EOS    = 2

	FRAME_KEY   = 1
	FRAME_INTER = 2

	VIDEO_H264 = 7
)

var (
	PUBLISH = "publish"
	PLAY    = "play"
)

// Header can be converted to AudioHeaderInfo or VideoHeaderInfo
type Packet struct {
	IsAudio    bool
	IsVideo    bool
	IsMetadata bool
	TimeStamp  uint32 // dts
	Header     PacketHeader
	Data       []byte
	// Generation identifies the publisher that produced the packet. It is set
	// by the stream fan-out so a viewer that has been migrated to a new
	// publisher can drop packets of the previous one that were already in
	// flight. Zero means "not tagged".
	Generation uint64
}

type PacketHeader interface {
}

type AudioPacketHeader interface {
	PacketHeader
	SoundFormat() uint8
	AACPacketType() uint8
}

type VideoPacketHeader interface {
	PacketHeader
	IsKeyFrame() bool
	IsSeq() bool
	CodecID() uint8
	CompositionTime() int32
}

type Demuxer interface {
	Demux(*Packet) (ret *Packet, err error)
}

type Muxer interface {
	Mux(*Packet, io.Writer) error
}

type SampleRater interface {
	SampleRate() (int, error)
}

type CodecParser interface {
	SampleRater
	Parse(*Packet, io.Writer) error
}

type GetWriter interface {
	GetWriter(Info) WriteCloser
}

type Handler interface {
	HandleReader(ReadCloser)
	HandleWriter(WriteCloser)
}

type Alive interface {
	Alive() bool
}

type Closer interface {
	Info() Info
	Close(error)
}

type CalcTime interface {
	CalcBaseTimestamp()
}

type Info struct {
	Type  string
	Key   string
	URL   string
	UID   string
	Inter bool
}

func (self Info) IsInterval() bool {
	return self.Inter
}

func (i Info) String() string {
	return fmt.Sprintf("<Type: %s, key: %s, URL: %s, UID: %s, Inter: %v>",
		i.Type, i.Key, i.URL, i.UID, i.Inter)
}

type ReadCloser interface {
	Closer
	Alive
	Read(*Packet) error
}

type WriteCloser interface {
	Closer
	Alive
	CalcTime
	Write(Packet) error
}

// IsVideoSeqPacket reports whether p carries the video codec sequence header
// (e.g. the H.264 SPS/PPS record). A decoder cannot start without it.
func IsVideoSeqPacket(p Packet) bool {
	if !p.IsVideo || p.Header == nil {
		return false
	}
	vh, ok := p.Header.(VideoPacketHeader)
	return ok && vh.IsSeq()
}

// IsAudioSeqPacket reports whether p carries the audio codec sequence header
// (e.g. the AAC AudioSpecificConfig). A decoder cannot start without it.
func IsAudioSeqPacket(p Packet) bool {
	if !p.IsAudio || p.IsMetadata || p.Header == nil {
		return false
	}
	ah, ok := p.Header.(AudioPacketHeader)
	return ok && ah.SoundFormat() == SOUND_AAC && ah.AACPacketType() == AAC_SEQHDR
}

// IsKeyFramePacket reports whether p is a decodable video key frame. Sequence
// headers do not count: they are handled by IsVideoSeqPacket.
func IsKeyFramePacket(p Packet) bool {
	if !p.IsVideo || p.Header == nil {
		return false
	}
	vh, ok := p.Header.(VideoPacketHeader)
	return ok && vh.IsKeyFrame() && !vh.IsSeq()
}

// IsMetadataPacket reports whether p is an onMetaData / @setDataFrame tag.
func IsMetadataPacket(p Packet) bool {
	return p.IsMetadata
}

// IsEssentialPacket reports whether p is required for a viewer to begin
// decoding: metadata, codec sequence headers or a key frame.
func IsEssentialPacket(p Packet) bool {
	return IsMetadataPacket(p) ||
		IsVideoSeqPacket(p) ||
		IsAudioSeqPacket(p) ||
		IsKeyFramePacket(p)
}
