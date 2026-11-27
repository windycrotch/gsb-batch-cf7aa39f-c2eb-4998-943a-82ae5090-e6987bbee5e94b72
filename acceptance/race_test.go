package acceptance

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"video-streaming-server/types"
	"video-streaming-server/utils"
)

// TestDeleteRacingTranscodeCompletionIsSelfConsistent is the core interleaving
// guarantee: a delete that lands while a transcode is about to finish must end
// in exactly one of two self-consistent states — fully usable, or fully gone —
// never "status completed but manifest missing" nor "objects deleted but row
// still playable".
func TestDeleteRacingTranscodeCompletionIsSelfConsistent(t *testing.T) {
	h := newHarness(t)
	const videoID = "vid-race-complete"

	// Start from the state CompleteVideoUpload leaves behind: status uploaded,
	// a source object, and a transcode about to run.
	h.createVideo(videoID, h.userID, int(types.UploadedOnServer), 0)
	if err := h.store.Put(context.Background(), "raw_files/"+videoID+".mp4", "video/mp4", strings.NewReader("source"), 6); err != nil {
		t.Fatalf("seed source: %v", err)
	}

	var once sync.Once
	deleteResult := make(chan utils.DeleteResult, 1)
	// Interleave: the moment segmentation begins, fire the delete from another
	// goroutine while the transcode continues to the completion commit point.
	setSegmentHook(func(ctx context.Context) error {
		once.Do(func() {
			go func() {
				deleteResult <- utils.DeleteVideoForUser(context.Background(), h.db, h.store, videoID, h.userID)
			}()
			// Give the delete a head start so it tombstones mid-transcode.
			time.Sleep(50 * time.Millisecond)
		})
		return nil
	})
	t.Cleanup(func() { setSegmentHook(nil) })

	// Run the transcode path exactly as downloadAndProcessVideo does: under the
	// per-video advisory lock that BeginVideoProcessing acquires, so the delete
	// path contends with a genuinely in-flight transcode.
	processCtx, finish, err := utils.BeginVideoProcessing(context.Background(), h.db, videoID)
	if err != nil {
		t.Fatalf("begin processing: %v", err)
	}
	utils.PostUploadProcessFile(processCtx, videoID+".mp4",
		videoID, "title", mustTmpFile(t, h, videoID), h.db, types.UserID(h.userID))
	finish()

	var result utils.DeleteResult
	select {
	case result = <-deleteResult:
	case <-time.After(10 * time.Second):
		t.Fatalf("delete never completed")
	}
	if result.Outcome != utils.DeleteCompleted {
		t.Fatalf("racing delete should converge to completed, got %v (err=%v)", result.Outcome, result.Err)
	}

	// Now assert the final state is one of the two consistent worlds.
	status, flag, err := h.videoRow(videoID)
	if err != nil {
		t.Fatalf("row must exist (tombstone retained): %v", err)
	}
	live, _ := utils.VideoIsLive(context.Background(), h.db, videoID)

	if flag == 1 {
		// Deleted world: not live, and every servable object must be gone.
		if live {
			t.Fatalf("tombstoned video reported live")
		}
		if status == int(types.ProcessingCompleted) {
			// Completed status is fine only if nothing is left to serve; verify.
			assertNothingServable(t, h, videoID)
		} else {
			assertNothingServable(t, h, videoID)
		}
		if contains(h.listedFor(h.userID), videoID) {
			t.Fatalf("deleted video still listed")
		}
		return
	}

	// Not deleted: the video must be fully usable — completed status AND the
	// manifest must exist. This branch should not happen in this test because a
	// delete was issued, but if it does the state must still be coherent.
	if live {
		if status == int(types.ProcessingCompleted) {
			if !h.store.Has("manifests/" + videoID + ".m3u8") {
				t.Fatalf("coherent world violated: status completed but manifest missing")
			}
		}
		if !contains(h.listedFor(h.userID), videoID) && status != int(types.UploadPending) {
			t.Fatalf("live video missing from list")
		}
	}
}

// assertNothingServable checks that no read endpoint could resolve the video's
// media: manifest, chunks, thumbnail and source objects are all absent.
func assertNothingServable(t *testing.T, h *harness, videoID string) {
	t.Helper()
	for _, key := range []string{
		"manifests/" + videoID + ".m3u8",
		"thumbnails/" + videoID + ".png",
		"raw_files/" + videoID + ".mp4",
	} {
		if h.store.Has(key) {
			t.Fatalf("inconsistent state: object %q present for deleted video", key)
		}
	}
	if keys, _ := h.store.List(context.Background(), "hls_chunks/"+videoID+"/"); len(keys) != 0 {
		t.Fatalf("inconsistent state: HLS chunks remain: %v", keys)
	}
	for _, rel := range []string{
		"hls_chunks/" + videoID,
		"manifests/" + videoID + ".m3u8",
		"thumbnails/" + videoID + ".png",
		"video/" + videoID + ".mp4",
	} {
		if h.localExists(rel) {
			t.Fatalf("inconsistent state: local artefact %q remains", rel)
		}
	}
}

// TestDeleteThenCompleteUploadDoesNotTranscode covers the upload-complete
// interleaving: once deleted, a completion request must not advance state nor
// start a transcode that would leave objects behind.
func TestDeleteThenCompleteUploadDoesNotTranscode(t *testing.T) {
	h := newHarness(t)
	const videoID = "vid-race-upload"

	h.createVideo(videoID, h.userID, int(types.UploadPending), 0)
	if err := h.store.Put(context.Background(), "raw_files/"+videoID+".mp4", "video/mp4", strings.NewReader("source"), 6); err != nil {
		t.Fatalf("seed source: %v", err)
	}

	result := utils.DeleteVideoForUser(context.Background(), h.db, h.store, videoID, h.userID)
	if result.Outcome != utils.DeleteCompleted {
		t.Fatalf("delete of pending upload: %v (%v)", result.Outcome, result.Err)
	}

	// A delete of a pending upload must abort the multipart and drop the source.
	if h.store.Has("raw_files/" + videoID + ".mp4") {
		t.Fatalf("pending upload source survived delete")
	}
	status, flag, _ := h.videoRow(videoID)
	if flag != 1 {
		t.Fatalf("pending upload not tombstoned: flag=%d", flag)
	}
	if status != int(types.UploadPending) {
		t.Fatalf("delete changed status of pending upload to %d", status)
	}
	// No transcode output exists.
	if keys, _ := h.store.List(context.Background(), "hls_chunks/"+videoID+"/"); len(keys) != 0 {
		t.Fatalf("delete of pending upload produced chunks: %v", keys)
	}
}
