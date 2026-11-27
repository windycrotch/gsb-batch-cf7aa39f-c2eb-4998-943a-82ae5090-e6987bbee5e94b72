package nexushls

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/hvantoan/nexushls/pkg/playlist"
)

// clientPlaylistReloadInterval is the delay between playlist reloads while
// waiting for a segment that is inside the window but not ready yet.
const clientPlaylistReloadInterval = 100 * time.Millisecond

// errSegmentNotReady is returned by fillSegmentQueue when the next segment
// is still within the playlist window (or right after it) but has not been
// published by the server yet. It is a transient condition: reloading the
// playlist is enough to make progress.
var errSegmentNotReady = errors.New("next segment not ready yet")

// errPreloadHintUnavailable is returned by downloadPreloadHint when the
// hinted part cannot be delivered (HTTP 404). In low-latency mode this is a
// recoverable condition: the loop reloads the playlist and falls back to the
// regular segment path instead of terminating the stream.
var errPreloadHintUnavailable = errors.New("preload hint is not available")

func findSegmentWithInvPosition(segments []*playlist.MediaSegment, invPos int) (*playlist.MediaSegment, int) {
	index := len(segments) - invPos
	if index < 0 {
		return nil, 0
	}

	return segments[index], index
}

func findSegmentWithID(seqNo int, segments []*playlist.MediaSegment, id int) (*playlist.MediaSegment, int, int) {
	index := int(int64(id) - int64(seqNo))
	if index < 0 || index >= len(segments) {
		return nil, 0, 0
	}

	return segments[index], index, len(segments) - index
}

func dateTimeOfPreloadHint(pl *playlist.Media) *time.Time {
	if len(pl.Segments) == 0 {
		return nil
	}

	lastSeg := pl.Segments[len(pl.Segments)-1]
	if lastSeg.DateTime == nil {
		return nil
	}

	d := lastSeg.DateTime.Add(lastSeg.Duration)

	for _, part := range pl.Parts {
		d = d.Add(part.Duration)
	}

	return &d
}

// sleepWithContext waits for the given duration, returning false immediately
// if the context is canceled.
func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

type clientStreamDownloader struct {
	isLeading                bool
	httpClient               *http.Client
	onRequest                ClientOnRequestFunc
	onDownloadStreamPlaylist ClientOnDownloadStreamPlaylistFunc
	onDownloadSegment        ClientOnDownloadSegmentFunc
	onDownloadPart           ClientOnDownloadPartFunc
	onDecodeError            ClientOnDecodeErrorFunc
	onRecovery               ClientOnRecoveryFunc
	playlistURL              *url.URL
	firstPlaylist            *playlist.Media
	rp                       *clientRoutinePool
	setStreamTracks          clientOnStreamTracksFunc
	setStreamEnded           func(context.Context)
	setLeadingTimeConv       func(clientTimeConv)
	getLeadingTimeConv       func(context.Context) (clientTimeConv, bool)

	segmentQueue *clientSegmentQueue
	curSegmentID *int

	// latestPlaylist is the most recently downloaded playlist. It is shared
	// between the traditional and low-latency paths so a mode switch resumes
	// from the current window instead of a stale one.
	latestPlaylist *playlist.Media

	// lowLatency is true while the downloader is pulling through the
	// preload hint (low-latency path), false on the regular segment path.
	lowLatency bool

	// catchingUp is set right after a re-alignment. The player is then at the
	// oldest segment of the window and must be allowed to advance through it
	// even though the inverse position temporarily exceeds the live maximum
	// distance, until it catches up with the live edge again.
	catchingUp bool
}

func (d *clientStreamDownloader) run(ctx context.Context) error {
	if d.firstPlaylist == nil {
		var err error
		d.firstPlaylist, err = d.downloadPlaylist(ctx, false)
		if err != nil {
			return err
		}
	}

	d.segmentQueue = &clientSegmentQueue{}
	d.segmentQueue.initialize()

	if d.firstPlaylist.Map != nil && d.firstPlaylist.Map.URI != "" {
		byts, err := d.downloadSegment(
			ctx,
			d.firstPlaylist.Map.URI,
			d.firstPlaylist.Map.ByteRangeStart,
			d.firstPlaylist.Map.ByteRangeLength)
		if err != nil {
			return err
		}

		proc := &clientStreamProcessorFMP4{
			ctx:                ctx,
			isLeading:          d.isLeading,
			initFile:           byts,
			segmentQueue:       d.segmentQueue,
			rp:                 d.rp,
			setStreamTracks:    d.setStreamTracks,
			setStreamEnded:     d.setStreamEnded,
			setLeadingTimeConv: d.setLeadingTimeConv,
			getLeadingTimeConv: d.getLeadingTimeConv,
		}
		proc.initialize()
		d.rp.add(proc)
	} else {
		proc := &clientStreamProcessorMPEGTS{
			onDecodeError:      d.onDecodeError,
			isLeading:          d.isLeading,
			segmentQueue:       d.segmentQueue,
			rp:                 d.rp,
			setStreamTracks:    d.setStreamTracks,
			setStreamEnded:     d.setStreamEnded,
			setLeadingTimeConv: d.setLeadingTimeConv,
			getLeadingTimeConv: d.getLeadingTimeConv,
		}
		proc.initialize()
		d.rp.add(proc)
	}

	return d.runLoop(ctx, d.firstPlaylist)
}

// supportsLowLatency reports whether the playlist can be consumed through
// the low-latency path: the server must support blocking reload and must
// currently advertise a preload hint.
func (d *clientStreamDownloader) supportsLowLatency(pl *playlist.Media) bool {
	return pl.ServerControl != nil &&
		pl.ServerControl.CanBlockReload &&
		pl.PreloadHint != nil
}

// runLoop dispatches pulling to the low-latency or the traditional path.
// The two paths hand control over to each other when the preload hint
// disappears (degrade) or reappears (restore), so a playlist change never
// terminates the stream.
func (d *clientStreamDownloader) runLoop(ctx context.Context, pl *playlist.Media) error {
	d.latestPlaylist = pl
	d.lowLatency = d.supportsLowLatency(pl)

	for {
		if d.lowLatency {
			err := d.runLowLatency(ctx)
			if err != nil {
				return err
			}
		} else {
			err := d.runTraditional(ctx)
			if err != nil {
				return err
			}
		}
	}
}

// runLowLatency pulls partial segments through the preload hint. It switches
// the downloader back to the traditional path when the hint disappears.
func (d *clientStreamDownloader) runLowLatency(ctx context.Context) error {
	for {
		pl := d.latestPlaylist
		hintSegmentID := pl.MediaSequence + len(pl.Segments)

		byts, err := d.downloadPreloadHint(ctx, pl.PreloadHint)
		if err != nil {
			if !errors.Is(err, errPreloadHintUnavailable) {
				return err
			}

			// The hinted part is gone. Reload the playlist: if the hint is
			// still advertised, keep waiting on the low-latency path;
			// otherwise degrade to the regular segment path.
			pl, err = d.downloadPlaylist(ctx, pl.ServerControl.CanSkipUntil != nil)
			if err != nil {
				return err
			}
			d.latestPlaylist = pl

			if pl.PreloadHint != nil {
				continue
			}

			d.emitRecovery(ClientRecoveryEvent{
				Type:          ClientRecoveryDegrade,
				Reason:        "preload hint is not available and disappeared, falling back to regular segment pulling",
				FromSegmentID: &hintSegmentID,
				MediaSequence: pl.MediaSequence,
			})

			d.lowLatency = false
			return nil
		}

		// The hint points at the segment that is not complete yet. Remember
		// its sequence number so that, if pulling degrades to the traditional
		// path right after, the same content is never pushed again once the
		// segment becomes complete and enters the playlist.
		d.curSegmentID = &hintSegmentID

		d.segmentQueue.push(&segmentData{
			dateTime: dateTimeOfPreloadHint(pl),
			payload:  byts,
		})

		pl, err = d.downloadPlaylist(ctx, pl.ServerControl.CanSkipUntil != nil)
		if err != nil {
			return err
		}
		d.latestPlaylist = pl

		if pl.PreloadHint == nil {
			d.emitRecovery(ClientRecoveryEvent{
				Type:          ClientRecoveryDegrade,
				Reason:        "preload hint disappeared, falling back to regular segment pulling",
				FromSegmentID: &hintSegmentID,
				MediaSequence: pl.MediaSequence,
			})

			d.lowLatency = false
			return nil
		}
	}
}

// runTraditional pulls complete segments. It switches the downloader to the
// low-latency path as soon as a playlist advertises a preload hint again.
func (d *clientStreamDownloader) runTraditional(ctx context.Context) error {
	// fill once with the current playlist before entering the reload loop.
	if err := d.fillSegmentQueue(ctx, d.latestPlaylist); err != nil {
		if !errors.Is(err, errSegmentNotReady) {
			return err
		}
	}

	for {
		// reload before picking the next segment, so a window that just slid
		// (or a hint that just appeared) is taken into account immediately.
		pl, err := d.downloadPlaylist(ctx, false)
		if err != nil {
			return err
		}
		d.latestPlaylist = pl

		if d.supportsLowLatency(pl) {
			d.emitRecovery(ClientRecoveryEvent{
				Type:          ClientRecoveryRestore,
				Reason:        "preload hint available again, resuming low-latency pulling",
				ToSegmentID:   d.curSegmentID,
				MediaSequence: pl.MediaSequence,
			})

			d.lowLatency = true
			return nil
		}

		err = d.fillSegmentQueue(ctx, pl)
		if err != nil {
			if !errors.Is(err, errSegmentNotReady) {
				return err
			}

			// The target segment is not available yet: wait without blocking
			// cancellation, then reload the playlist.
			if !sleepWithContext(ctx, clientPlaylistReloadInterval) {
				return fmt.Errorf("terminated")
			}
			continue
		}

		// let the processor consume the segment before pulling another one,
		// but keep cancellation responsive.
		ok := d.segmentQueue.waitUntilSizeIsBelow(ctx, 1)
		if !ok {
			return fmt.Errorf("terminated")
		}
	}
}

func (d *clientStreamDownloader) emitRecovery(ev ClientRecoveryEvent) {
	if d.onRecovery != nil {
		d.onRecovery(ev)
	}
}

func (d *clientStreamDownloader) downloadPlaylist(
	ctx context.Context,
	skipUntil bool,
) (*playlist.Media, error) {
	ur := d.playlistURL

	if skipUntil {
		newUR := cloneURL(ur)
		q := newUR.Query()
		q.Add("_HLS_skip", "YES")
		newUR.RawQuery = q.Encode()
		ur = newUR
	}

	d.onDownloadStreamPlaylist(ur.String())

	pl, err := clientDownloadPlaylist(ctx, d.httpClient, d.onRequest, ur)
	if err != nil {
		return nil, err
	}

	plt, ok := pl.(*playlist.Media)
	if !ok {
		return nil, fmt.Errorf("invalid playlist")
	}

	return plt, nil
}

func (d *clientStreamDownloader) downloadPreloadHint(
	ctx context.Context,
	preloadHint *playlist.MediaPreloadHint,
) ([]byte, error) {
	u, err := clientAbsoluteURL(d.playlistURL, preloadHint.URI)
	if err != nil {
		return nil, err
	}

	d.onDownloadPart(u.String())

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}

	if preloadHint.ByteRangeLength != nil {
		req.Header.Add("Range", "bytes="+strconv.FormatUint(preloadHint.ByteRangeStart, 10)+
			"-"+strconv.FormatUint(preloadHint.ByteRangeStart+*preloadHint.ByteRangeLength-1, 10))
	}

	d.onRequest(req)

	res, err := d.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()

	if res.StatusCode == http.StatusNotFound {
		// The hinted part is not (and will not become) available. This is
		// recoverable: the caller reloads the playlist and degrades.
		return nil, errPreloadHintUnavailable
	}

	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusPartialContent {
		return nil, fmt.Errorf("bad status code: %d", res.StatusCode)
	}

	byts, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}

	return byts, nil
}

func (d *clientStreamDownloader) downloadSegment(
	ctx context.Context,
	uri string,
	start *uint64,
	length *uint64,
) ([]byte, error) {
	u, err := clientAbsoluteURL(d.playlistURL, uri)
	if err != nil {
		return nil, err
	}

	d.onDownloadSegment(u.String())

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}

	if length != nil {
		if start == nil {
			v := uint64(0)
			start = &v
		}
		req.Header.Add("Range", "bytes="+strconv.FormatUint(*start, 10)+
			"-"+strconv.FormatUint(*start+*length-1, 10))
	}

	d.onRequest(req)

	res, err := d.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusPartialContent {
		return nil, fmt.Errorf("bad status code: %d", res.StatusCode)
	}

	byts, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}

	return byts, nil
}

// realignToWindow moves the download position to the oldest segment still
// present in the playlist, after the target segment has slid out of the
// window. Already delivered segments are never touched: the new position is
// always ahead of the last delivered segment because the whole window moved.
func (d *clientStreamDownloader) realignToWindow(
	pl *playlist.Media,
	targetID int,
) (*playlist.MediaSegment, int) {
	seg := pl.Segments[0]
	segPos := 0
	newID := pl.MediaSequence + segPos

	d.emitRecovery(ClientRecoveryEvent{
		Type:          ClientRecoveryRealign,
		Reason:        "target segment slid out of the playlist window, re-aligning to the oldest available segment",
		FromSegmentID: &targetID,
		ToSegmentID:   &newID,
		MediaSequence: pl.MediaSequence,
	})

	// allow the player to traverse the window back toward the live edge
	// without tripping the "playback is too late" protection.
	d.catchingUp = true

	return seg, segPos
}

func (d *clientStreamDownloader) fillSegmentQueue(
	ctx context.Context,
	pl *playlist.Media,
) error {
	var seg *playlist.MediaSegment
	var segPos int
	realigned := false

	if d.curSegmentID == nil {
		if d.firstPlaylist.PlaylistType != nil &&
			*d.firstPlaylist.PlaylistType == playlist.MediaPlaylistTypeVOD {
			// VOD stream: start from the beginning
			if len(pl.Segments) == 0 {
				return fmt.Errorf("no segments found")
			}
			seg = pl.Segments[0]
		} else {
			// live stream: start from clientLiveInitialDistance
			seg, segPos = findSegmentWithInvPosition(pl.Segments, clientLiveInitialDistance)
			if seg == nil {
				return fmt.Errorf("there aren't enough segments to fill the buffer")
			}
		}
	} else {
		targetID := *d.curSegmentID + 1
		var invPos int
		seg, segPos, invPos = findSegmentWithID(pl.MediaSequence, pl.Segments, targetID)
		if seg == nil {
			if targetID < pl.MediaSequence {
				// The target has been removed from the playlist window.
				// Re-align instead of terminating.
				seg, segPos = d.realignToWindow(pl, targetID)
				realigned = true
			} else {
				// The target is still inside or right after the window but
				// has not been published yet: wait for a playlist reload.
				return errSegmentNotReady
			}
		} else if !pl.Endlist && invPos > clientLiveMaxDistanceFromEnd && !d.catchingUp {
			return fmt.Errorf("playback is too late")
		}
	}

	// once the player reaches the live edge region again, the catch-up grace
	// period is over.
	if d.catchingUp {
		if invPosNow := len(pl.Segments) - segPos; invPosNow <= clientLiveMaxDistanceFromEnd {
			d.catchingUp = false
		}
	}

	v := pl.MediaSequence + segPos
	d.curSegmentID = &v

	byts, err := d.downloadSegment(ctx, seg.URI, seg.ByteRangeStart, seg.ByteRangeLength)
	if err != nil {
		return err
	}

	d.segmentQueue.push(&segmentData{
		dateTime: seg.DateTime,
		payload:  byts,
	})

	if !realigned && pl.Endlist && pl.Segments[len(pl.Segments)-1] == seg {
		d.segmentQueue.push(nil)
		<-ctx.Done()
		return fmt.Errorf("terminated")
	}

	return nil
}
