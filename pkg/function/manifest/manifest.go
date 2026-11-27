/*
Copyright 2022-2025 The nagare media authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package manifest

import (
	"bytes"
	"context"
	"fmt"
	"path"
	"sync"

	"go.uber.org/zap"

	"github.com/nagare-media/ingest/pkg/config/v1alpha1"
	"github.com/nagare-media/ingest/pkg/event"
	"github.com/nagare-media/ingest/pkg/function"
	"github.com/nagare-media/ingest/pkg/media"
	"github.com/nagare-media/ingest/pkg/volume"
)

type manifest struct {
	cfg v1alpha1.Function
	vol volume.Volume
	log *zap.SugaredLogger

	appPathPrefix string

	// mtx guards every field below. All manifest state mutations and playlist generations happen while it is held for
	// writing, so concurrent multi-track uploads for the same stream can never observe or produce a half-written or
	// cross-track playlist.
	mtx sync.RWMutex
	// hls is keyed by stream name and then by presentation SessionID so state from different ingest sessions of the
	// same stream name can never leak into each other.
	hls map[string]map[uint64]*hlsManifest
}

type hlsManifest struct {
	streamName string
	sessionID  uint64
	pathPrefix string

	audio hlsGroup
	video hlsGroup
}

type hlsGroup struct {
	tracks map[string]*hlsTrack
}

type hlsTrack struct {
	trk         *media.Track
	initSegment *hlsSegment
	segments    []*hlsSegment
}

type hlsSegment struct {
	path     string
	duration float64
}

func New(cfg v1alpha1.Function) (function.Function, error) {
	if err := function.CheckAndSetDefaults(&cfg); err != nil {
		return nil, err
	}

	fn := &manifest{
		cfg: cfg,
		hls: make(map[string]map[uint64]*hlsManifest),
	}

	return fn, nil
}

func (fn *manifest) Config() v1alpha1.Function {
	return fn.cfg
}

func (fn *manifest) Exec(ctx context.Context, execCtx function.ExecCtx) error {
	fn.log = execCtx.Logger()

	vol, ok := execCtx.VolumeRegistry().Get(fn.cfg.Manifest.VolumeRef.Name)
	if !ok {
		return fmt.Errorf("volume '%s' not found", fn.cfg.Manifest.VolumeRef.Name)
	}
	fn.vol = vol

	fn.appPathPrefix = execCtx.PathPrefix()

	eventStream := execCtx.App().EventStream().Sub()
	defer execCtx.App().EventStream().Desub(eventStream)

	for {
		select {
		case <-ctx.Done():
			// TODO: cleanup
			return nil

		case es := <-eventStream:
			switch e := es.(type) {
			case *event.StreamEvent:
				switch e.Type {
				case event.StreamStopEvent:
					fn.handleStreamStop(e)
				}

			case *event.InitSegmentEvent:
				switch e.Type {
				case event.InitSegmentCommittedEvent:
					fn.handleInitSegmentCommitted(e)
				}

			case *event.FragmentEvent:
				switch e.Type {
				case event.FragmentCommittedEvent:
					fn.handleFragmentCommitted(e)
				}
			}
		}
	}
}

func (fn *manifest) handleStreamStop(e *event.StreamEvent) {
	// Drop all in-memory state of the finalized session. Events already buffered in the channel for this session are
	// still processed afterwards, but find no state anymore and are ignored. A same-name stream republish starts from
	// an empty manifest.
	presentation := e.Stream

	fn.mtx.Lock()
	defer fn.mtx.Unlock()

	sessions, ok := fn.hls[presentation.Name]
	if !ok {
		return
	}
	if _, ok := sessions[presentation.SessionID]; !ok {
		return
	}
	delete(sessions, presentation.SessionID)
	if len(sessions) == 0 {
		delete(fn.hls, presentation.Name)
	}
}

func (fn *manifest) handleInitSegmentCommitted(e *event.InitSegmentEvent) {
	presentation := e.Track.SwitchingSet.Presentation
	streamName := presentation.Name
	sessionID := presentation.SessionID

	fn.mtx.Lock()
	defer fn.mtx.Unlock()

	hls := fn.getOrCreateHLSMaster(streamName, sessionID)

	hlsTrk := &hlsTrack{
		trk: e.Track,
		initSegment: &hlsSegment{
			path: path.Base(e.File.Name()),
		},
	}

	trackName := path.Join(e.Track.SwitchingSet.Name, e.Track.Name)
	switch e.Track.CMAFHeader.Moov.Trak.Mdia.Hdlr.HandlerType {
	case "vide":
		hls.video.tracks[trackName] = hlsTrk
	case "soun":
		hls.audio.tracks[trackName] = hlsTrk
	}

	fn.writeHLSMasterPlaylist(hls)
}

func (fn *manifest) handleFragmentCommitted(e *event.FragmentEvent) {
	presentation := e.Track.SwitchingSet.Presentation
	streamName := presentation.Name
	sessionID := presentation.SessionID
	trackName := path.Join(e.Track.SwitchingSet.Name, e.Track.Name)

	fn.mtx.Lock()
	defer fn.mtx.Unlock()

	hls, ok := fn.hls[streamName][sessionID]
	if !ok {
		// The session this fragment belongs to has been finalized (or never registered an init segment here). It must
		// not appear in any playlist, including a playlist of a newer same-name session.
		fn.log.Error("dropping fragment: stream session not found")
		return
	}

	// check audio then video; a track's media playlist only ever contains its own fragments
	hlsTrk, ok := hls.audio.tracks[trackName]
	if !ok {
		hlsTrk, ok = hls.video.tracks[trackName]
	}
	if !ok {
		fn.log.Error("dropping fragment: track not found")
		return
	}

	ts, err := hlsTrk.trk.Timescale()
	if err != nil {
		fn.log.With("error", err).Error("failed to find track timescale")
		return
	}

	seg := &hlsSegment{
		path:     path.Base(e.File.Name()),
		duration: float64(e.Fragment.Duration()) / float64(ts),
	}
	hlsTrk.segments = append(hlsTrk.segments, seg)

	fn.writeMediaPlaylist(hls, hlsTrk)
}

// getOrCreateHLSMaster returns the manifest state for a stream session, creating it (empty) on first use. Caller must
// hold fn.mtx for writing.
func (fn *manifest) getOrCreateHLSMaster(streamName string, sessionID uint64) *hlsManifest {
	sessions, ok := fn.hls[streamName]
	if !ok {
		sessions = make(map[uint64]*hlsManifest)
		fn.hls[streamName] = sessions
	}

	hls, ok := sessions[sessionID]
	if !ok {
		hls = &hlsManifest{
			streamName: streamName,
			sessionID:  sessionID,
			pathPrefix: streamName,
		}
		hls.audio.tracks = make(map[string]*hlsTrack)
		hls.video.tracks = make(map[string]*hlsTrack)
		sessions[sessionID] = hls
	}
	return hls
}

// writePlaylist atomically writes data to filePath. The complete content is built in memory first and only handed to
// the volume via a non-in-place (temporary) writer that is renamed into place on Commit. On any failure the writer is
// aborted so that no half-written or corrupt file is left behind and the write lock is always released, allowing the
// next successful commit to rebuild the correct playlist. Caller must hold fn.mtx.
func (fn *manifest) writePlaylist(filePath string, data []byte) {
	file, err := fn.vol.OpenCreate(filePath)
	if err != nil {
		fn.log.With("error", err).Errorf("failed to open playlist: '%s'", filePath)
		return
	}

	fw, err := file.AcquireWriter(false)
	if err != nil {
		fn.log.With("error", err).Errorf("failed to acquire writer for playlist: '%s'", filePath)
		return
	}

	if _, err = fw.Write(data); err != nil {
		fn.log.With("error", err).Errorf("failed to write playlist: '%s'", filePath)
		if abortErr := fw.Abort(); abortErr != nil {
			fn.log.With("error", abortErr).Errorf("failed to abort playlist: '%s'", filePath)
		}
		return
	}

	if err = fw.Commit(); err != nil {
		// A failed commit never published the temporary file; report it but do not leave the writer locked.
		fn.log.With("error", err).Errorf("failed to commit playlist: '%s'", filePath)
	}
}

func (fn *manifest) writeHLSMasterPlaylist(hls *hlsManifest) {
	filePath := path.Join(fn.appPathPrefix, hls.pathPrefix, "master.m3u8")

	var buf bytes.Buffer

	// write header
	fmt.Fprintf(&buf, "#EXTM3U\n#EXT-X-VERSION:7\n")

	// write audio tracks
	i := -1
	for _, hlsTrk := range hls.audio.tracks {
		i++

		uri := path.Join("/", hlsTrk.trk.SwitchingSet.Name, hlsTrk.trk.Name, "index.m3u8")
		uri = uri[1:]

		def := "NO"
		if i == 0 {
			def = "YES"
		}

		fmt.Fprintf(&buf, "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"audio_%d\",DEFAULT=%s,URI=\"%s\"\n", i, def, uri)
	}

	// write video tracks
	for _, trk := range hls.video.tracks {
		uri := path.Join("/", trk.trk.SwitchingSet.Name, trk.trk.Name, "index.m3u8")
		uri = uri[1:]

		resStr := ""
		res, err := trk.trk.Resolution()
		if err == nil {
			resStr = fmt.Sprintf("RESOLUTION=%s,", res)
		}

		fmt.Fprintf(&buf, "#EXT-X-STREAM-INF:%sAUDIO=\"audio\"\n%s\n", resStr, uri)
	}

	fn.writePlaylist(filePath, buf.Bytes())
}

func (fn *manifest) writeMediaPlaylist(hls *hlsManifest, hlsTrk *hlsTrack) {
	filePath := path.Join("/", fn.appPathPrefix, hls.pathPrefix, hlsTrk.trk.SwitchingSet.Name, hlsTrk.trk.Name, "index.m3u8")

	// set target duration
	// assumption: all segments are of roughly equal duration
	targetDur := float64(1)
	if len(hlsTrk.segments) > 0 {
		targetDur = hlsTrk.segments[0].duration
	}

	var buf bytes.Buffer

	// write header
	fmt.Fprintf(&buf, "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:%f\n", targetDur)

	// write init segment
	fmt.Fprintf(&buf, "#EXT-X-MAP:URI=\"%s\"\n", hlsTrk.initSegment.path)

	// write segments
	for _, seg := range hlsTrk.segments {
		fmt.Fprintf(&buf, "#EXTINF:%f,\n%s\n", seg.duration, seg.path)
	}

	fn.writePlaylist(filePath, buf.Bytes())
}
