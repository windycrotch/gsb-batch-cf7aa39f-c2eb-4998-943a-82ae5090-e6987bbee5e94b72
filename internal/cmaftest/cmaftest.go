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

// Package cmaftest provides helpers to build valid CMAF initialization segments, fragments and in-memory media
// model objects used across the test suites.
package cmaftest

import (
	"bytes"

	mp4ff "github.com/Eyevinn/mp4ff/mp4"

	"github.com/nagare-media/ingest/pkg/media"
	mp4pkg "github.com/nagare-media/ingest/pkg/media/mp4"
)

const (
	VideoTimescale = 90000
	AudioTimescale = 48000
	SampleDuration = 1000
	TrackID        = 1
)

// BuildInitSegment builds an encoded CMAF initialization segment (ftyp + moov) containing a single fragmented track
// of the given media type ("video" or "audio").
func BuildInitSegment(mediaType string, timescale uint32) []byte {
	initSeg := mp4ff.CreateEmptyInit()
	initSeg.AddEmptyTrack(timescale, mediaType, "und")

	var buf bytes.Buffer
	if err := initSeg.Encode(&buf); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

// BuildFragment builds an encoded CMAF fragment (moof + mdat) with a single sync sample. baseMediaDecodeTime is used
// both as the fragment's tfdt decode time and as the ingest app's fragment file name, so fragments must be given
// increasing decode times to map to distinct files.
func BuildFragment(seqNumber uint32, baseMediaDecodeTime uint64) []byte {
	frag, err := mp4ff.CreateFragment(seqNumber, TrackID)
	if err != nil {
		panic(err)
	}

	data := []byte{0x00, 0x01, 0x02, 0x03}
	s := mp4ff.FullSample{
		Sample: mp4ff.Sample{
			Flags: mp4ff.SyncSampleFlags,
			Dur:   SampleDuration,
			Size:  uint32(len(data)),
		},
		DecodeTime: baseMediaDecodeTime,
	}
	frag.AddFullSample(s)

	var buf bytes.Buffer
	if err := frag.Encode(&buf); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

// BuildNonSyncFragment builds an encoded CMAF fragment whose single sample is not a sync sample. The ingest app only
// starts a new fragment file on a sync sample, so this is useful to test malformed/non-fragment-starting uploads.
func BuildNonSyncFragment(seqNumber uint32, baseMediaDecodeTime uint64) []byte {
	frag, err := mp4ff.CreateFragment(seqNumber, TrackID)
	if err != nil {
		panic(err)
	}

	data := []byte{0x04, 0x05}
	s := mp4ff.FullSample{
		Sample: mp4ff.Sample{
			Flags: mp4ff.NonSyncSampleFlags,
			Dur:   SampleDuration,
			Size:  uint32(len(data)),
		},
		DecodeTime: baseMediaDecodeTime,
	}
	frag.AddFullSample(s)

	var buf bytes.Buffer
	if err := frag.Encode(&buf); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

// NewPresentation creates a Presentation belonging to a new session and overrides the SessionID with the given one
// for deterministic tests.
func NewPresentation(name string, sessionID uint64) *media.Presentation {
	p := media.NewPresentation(name)
	p.SessionID = sessionID
	return p
}

// BuildTrack creates presentation -> switching set -> track with an initialized, valid in-memory CMAF header.
// handlerType must be "vide" (video) or "soun" (audio).
func BuildTrack(p *media.Presentation, switchingSetName, trackName, handlerType string) *media.Track {
	set := &media.SwitchingSet{Name: switchingSetName, Tracks: make(map[string]*media.Track)}
	p.AddSwitchingSet(set)

	trk := &media.Track{
		Name:        trackName,
		Format:      media.CMAF,
		Initialized: true,
		CMAFHeader:  buildCMAFHeader(handlerType),
	}
	set.AddTrack(trk)
	return trk
}

func buildCMAFHeader(handlerType string) *mp4ff.InitSegment {
	timescale := uint32(VideoTimescale)
	mediaType := "video"
	if handlerType == "soun" {
		timescale = AudioTimescale
		mediaType = "audio"
	}

	initSeg := mp4ff.CreateEmptyInit()
	trak := initSeg.AddEmptyTrack(timescale, mediaType, "und")

	if handlerType == "vide" {
		// a minimal visual sample entry makes Resolution() succeed and gives the master playlist a RESOLUTION attribute
		visual := mp4ff.CreateVisualSampleEntryBox("avc1", 640, 360, nil)
		trak.Mdia.Minf.Stbl.Stsd.AddChild(visual)
	}

	return initSeg
}

// FragmentWithDuration returns an ingest mp4.Fragment reporting the given duration, for fragment event fixtures.
func FragmentWithDuration(duration uint64) *mp4pkg.Fragment {
	moof := &mp4ff.MoofBox{}
	moof.AddChild(mp4ff.CreateMfhd(1))
	traf := &mp4ff.TrafBox{}
	moof.AddChild(traf)
	tfhd := mp4ff.CreateTfhd(TrackID)
	traf.AddChild(tfhd)
	traf.AddChild(mp4ff.CreateTfdt(0))
	trun := mp4ff.CreateTrun(0)
	trun.AddSample(mp4ff.Sample{Flags: mp4ff.SyncSampleFlags, Dur: uint32(duration), Size: 4})
	traf.AddChild(trun)

	return &mp4pkg.Fragment{
		Chunks: []*mp4pkg.Chunk{{Moof: moof}},
	}
}
