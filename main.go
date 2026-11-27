package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pion/webrtc/v3"
	"gopkg.in/yaml.v3"
)

var (
	version         string
	buildTime       string
	config          ConfigStruct
	videoTrack      *webrtc.TrackLocalStaticRTP
	audioTrack      *webrtc.TrackLocalStaticRTP
	iceServersArray []string
)

type IceServersStruct struct {
	IceServer string `yaml:"ice-server"`
}

type ConfigStruct struct {
	ServeIp          string             `yaml:"serve-ip"`
	ServePort        string             `yaml:"serve-port"`
	RtpHost          string             `yaml:"rtp-host"`
	EnableVideo      bool               `yaml:"enable-video"`
	EnableAudio      bool               `yaml:"enable-audio"`
	RtpVideoPort     int                `yaml:"rtp-video-port"`
	RtpAudioPort     int                `yaml:"rtp-audio-port"`
	VideoTrackName   string             `yaml:"video-track-name"`
	AudioTrackName   string             `yaml:"audio-track-name"`
	VideoCodec       string             `yaml:"video-codec"`
	AudioCodec       string             `yaml:"audio-codec"`
	IceServers       []IceServersStruct `yaml:"ice-servers"`
	ApiLocation      string             `yaml:"api-location"`
	AllowCrossOrigin bool               `yaml:"allow-cross-origin"`
}

func main() {
	log.Printf("Starting rtp2webrtc %s build on %s", version, buildTime)

	configFilePath := os.Getenv("RTP2WEBRTC_CONFIG_FILE_PATH")
	log.Printf("Loading configuration file located at %s", configFilePath)
	configFile, err := os.ReadFile(configFilePath)
	if err != nil {
		log.Fatal(err)
	}

	err = yaml.Unmarshal(configFile, &config)
	if err != nil {
		log.Fatal(err.Error())
	}

	for _, iceServer := range config.IceServers {
		iceServersArray = append(iceServersArray, iceServer.IceServer)
	}

	// Cancellation on SIGINT/SIGTERM drives the orderly shutdown in run().
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx); err != nil {
		log.Panicln(err)
	}
}

// run wires the RTP listeners, the HTTP API and the session registry together
// and blocks until ctx is cancelled. On cancellation it stops accepting new
// requests, closes every viewer's PeerConnection and stops every RTP listener
// so all UDP ports are released. It returns nil on a clean shutdown.
func run(ctx context.Context) error {
	// rtpListeners keeps a handle on every running UDP listener so that each
	// one can be stopped and its port released on shutdown. Disabled media
	// simply has no listener and holds no port.
	var rtpListeners []*rtpListener

	if config.EnableVideo {
		videoTrack = initWebrtcTrack("video", config.VideoCodec, config.VideoTrackName)
		rtpListeners = append(rtpListeners, listenRtp(config.RtpHost, config.RtpVideoPort, "video", videoTrack))
	}

	if config.EnableAudio {
		audioTrack = initWebrtcTrack("audio", config.AudioCodec, config.AudioTrackName)
		rtpListeners = append(rtpListeners, listenRtp(config.RtpHost, config.RtpAudioPort, "audio", audioTrack))
	}

	mux := http.NewServeMux()
	mux.HandleFunc(config.ApiLocation, OnConnect)

	httpServer := &http.Server{
		Addr:    config.ServeIp + ":" + config.ServePort,
		Handler: mux,
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- httpServer.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		log.Println("Shutting down")

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			log.Printf("HTTP server shutdown error: %v", err)
		}

		// Close only the connections of the sessions this process is serving;
		// each session closes its own PeerConnection, never another viewer's.
		peerSessions.closeAll()

		// Stop the RTP loops and release their UDP ports before returning so
		// callers can immediately rebind.
		for _, listener := range rtpListeners {
			listener.Stop()
		}
		return nil

	case err := <-serveErr:
		if err != nil && err != http.ErrServerClosed {
			return err
		}
		return nil
	}
}
