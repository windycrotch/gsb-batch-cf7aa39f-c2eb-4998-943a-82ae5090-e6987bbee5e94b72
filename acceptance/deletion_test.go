package acceptance

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"video-streaming-server/storage"
	"video-streaming-server/types"
	"video-streaming-server/utils"
)

func TestNormalDeleteRemovesEveryTrace(t *testing.T) {
	h := newHarness(t)
	const videoID = "vid-normal-delete"
	h.createVideo(videoID, h.userID, int(types.ProcessingCompleted), 0)
	h.seedCompletedAssets(videoID)

	listed := h.listedFor(h.userID)
	if !contains(listed, videoID) {
		t.Fatalf("precondition: video should be listed, got %v", listed)
	}

	result := utils.DeleteVideoForUser(context.Background(), h.db, h.store, videoID, h.userID)
	if result.Outcome != utils.DeleteCompleted {
		t.Fatalf("expected DeleteCompleted, got %v (err=%v)", result.Outcome, result.Err)
	}

	// List no longer contains it.
	if contains(h.listedFor(h.userID), videoID) {
		t.Fatalf("deleted video still listed")
	}

	// Row is tombstoned, not removed, so a retry can converge and audit works.
	status, flag, err := h.videoRow(videoID)
	if err != nil {
		t.Fatalf("row should still exist (tombstoned): %v", err)
	}
	if flag != 1 {
		t.Fatalf("delete_flag = %d, want 1", flag)
	}
	if status != int(types.ProcessingCompleted) {
		t.Fatalf("status changed unexpectedly to %d", status)
	}

	// No object the read endpoints could serve is left.
	for _, key := range []string{
		"raw_files/" + videoID + ".mp4",
		"manifests/" + videoID + ".m3u8",
		"thumbnails/" + videoID + ".png",
		"hls_chunks/" + videoID + "/seg0.ts",
		"hls_chunks/" + videoID + "/seg1.ts",
	} {
		if h.store.Has(key) {
			t.Fatalf("object %q survived deletion", key)
		}
	}
	if keys, _ := h.store.List(context.Background(), "hls_chunks/"+videoID+"/"); len(keys) != 0 {
		t.Fatalf("HLS chunk prefix not swept: %v", keys)
	}

	// No local artefact is left either.
	for _, rel := range []string{
		"hls_chunks/" + videoID,
		"manifests/" + videoID + ".m3u8",
		"thumbnails/" + videoID + ".png",
		"video/" + videoID + ".mp4",
	} {
		if h.localExists(rel) {
			t.Fatalf("local artefact %q survived deletion", rel)
		}
	}
}

func TestDeleteIsIdempotentForRepeatedCalls(t *testing.T) {
	h := newHarness(t)
	const videoID = "vid-repeat"
	h.createVideo(videoID, h.userID, int(types.ProcessingCompleted), 0)
	h.seedCompletedAssets(videoID)

	first := utils.DeleteVideoForUser(context.Background(), h.db, h.store, videoID, h.userID)
	if first.Outcome != utils.DeleteCompleted {
		t.Fatalf("first delete: %v (%v)", first.Outcome, first.Err)
	}
	// Second delete of an already tombstoned, fully cleaned video must also
	// report completion rather than 404, and must not touch anything.
	second := utils.DeleteVideoForUser(context.Background(), h.db, h.store, videoID, h.userID)
	if second.Outcome != utils.DeleteCompleted {
		t.Fatalf("repeated delete should converge to completed, got %v (err=%v)", second.Outcome, second.Err)
	}
	if h.videoCount(videoID) != 1 {
		t.Fatalf("repeated delete changed the row count")
	}
}

func TestDeleteUnknownVideoIsNotFound(t *testing.T) {
	h := newHarness(t)
	result := utils.DeleteVideoForUser(context.Background(), h.db, h.store, "does-not-exist", h.userID)
	if result.Outcome != utils.DeleteNotFound {
		t.Fatalf("expected DeleteNotFound, got %v", result.Outcome)
	}
}

func TestDeleteOtherUsersVideoIsNotFoundAndHarmless(t *testing.T) {
	h := newHarness(t)
	const videoID = "vid-someone-else"
	h.createVideo(videoID, h.otherID, int(types.ProcessingCompleted), 0)
	h.seedCompletedAssets(videoID)

	result := utils.DeleteVideoForUser(context.Background(), h.db, h.store, videoID, h.userID)
	if result.Outcome != utils.DeleteNotFound {
		t.Fatalf("cross-user delete should be NotFound, got %v", result.Outcome)
	}
	// The other user's video must be untouched.
	_, flag, err := h.videoRow(videoID)
	if err != nil {
		t.Fatalf("other user's row should exist: %v", err)
	}
	if flag != 0 {
		t.Fatalf("cross-user delete flipped delete_flag to %d", flag)
	}
	if !h.store.Has("manifests/" + videoID + ".m3u8") {
		t.Fatalf("cross-user delete removed another user's manifest")
	}
	// And it still appears for its owner.
	if !contains(h.listedFor(h.otherID), videoID) {
		t.Fatalf("other user's video disappeared from their list")
	}
}

func TestDeleteWithCleanupFailureReportsPendingThenRetryConverges(t *testing.T) {
	h := newHarness(t)
	const videoID = "vid-retry"
	h.createVideo(videoID, h.userID, int(types.ProcessingCompleted), 0)
	h.seedCompletedAssets(videoID)

	failingKey := "manifests/" + videoID + ".m3u8"
	h.store.FailDelete = func(key string) error {
		if key == failingKey {
			return errTransient
		}
		return nil
	}

	first := utils.DeleteVideoForUser(context.Background(), h.db, h.store, videoID, h.userID)
	if first.Outcome != utils.DeletePending {
		t.Fatalf("expected DeletePending on cleanup failure, got %v", first.Outcome)
	}
	// Even though cleanup failed, the video is gone from every read path.
	if contains(h.listedFor(h.userID), videoID) {
		t.Fatalf("tombstoned video still listed after failed cleanup")
	}
	_, flag, err := h.videoRow(videoID)
	if err != nil || flag != 1 {
		t.Fatalf("video should be tombstoned after failed cleanup: err=%v flag=%d", err, flag)
	}
	if !h.store.Has(failingKey) {
		t.Fatalf("precondition: manifest should still be present while delete fails")
	}

	// Clear the fault and retry the same request; it must converge.
	h.store.FailDelete = nil
	second := utils.DeleteVideoForUser(context.Background(), h.db, h.store, videoID, h.userID)
	if second.Outcome != utils.DeleteCompleted {
		t.Fatalf("retry should converge to DeleteCompleted, got %v (err=%v)", second.Outcome, second.Err)
	}
	if h.store.Has(failingKey) {
		t.Fatalf("manifest still present after successful retry")
	}
	// The recorded error is cleared once cleanup succeeds.
	var deleteErr *string
	if err := h.db.QueryRow(`SELECT delete_error FROM videos WHERE video_id=$1`, videoID).Scan(&deleteErr); err != nil {
		t.Fatalf("read delete_error: %v", err)
	}
	if deleteErr != nil && *deleteErr != "" {
		t.Fatalf("delete_error should be cleared, got %q", *deleteErr)
	}
}

func TestCancelledTranscodeLeavesNoResidue(t *testing.T) {
	h := newHarness(t)
	const videoID = "vid-cancel"
	// Video is uploaded and being transcoded.
	h.createVideo(videoID, h.userID, int(types.UploadedOnServer), 0)
	// Pretend a partial transcode already produced local chunks + a thumbnail
	// object in storage.
	h.writeLocal("hls_chunks/"+videoID+"/seg0.ts", "ts")
	h.writeLocal("manifests/"+videoID+".m3u8", "#EXTM3U")
	h.writeLocal("thumbnails/"+videoID+".png", "png")
	h.writeLocal("video/"+videoID+".mp4", "source")
	if err := h.store.Put(context.Background(), "thumbnails/"+videoID+".png", "image/png", strings.NewReader("png"), 3); err != nil {
		t.Fatalf("seed thumbnail object: %v", err)
	}

	// Cancel cleanup is exactly what PostUploadProcessFile calls on its
	// cancelled branch.
	utils.CleanupCancelledProcessing(videoID, videoID+".mp4")

	for _, rel := range []string{
		"hls_chunks/" + videoID,
		"manifests/" + videoID + ".m3u8",
		"thumbnails/" + videoID + ".png",
		"video/" + videoID + ".mp4",
	} {
		if h.localExists(rel) {
			t.Fatalf("cancelled transcode left local artefact %q", rel)
		}
	}
	for _, key := range []string{"thumbnails/" + videoID + ".png", "manifests/" + videoID + ".m3u8"} {
		if h.store.Has(key) {
			t.Fatalf("cancelled transcode left object %q", key)
		}
	}
	if keys, _ := h.store.List(context.Background(), "hls_chunks/"+videoID+"/"); len(keys) != 0 {
		t.Fatalf("cancelled transcode left chunks: %v", keys)
	}
}

func TestDeleteDuringTranscodeConvergesToUnavailable(t *testing.T) {
	h := newHarness(t)
	const videoID = "vid-race"
	h.createVideo(videoID, h.userID, int(types.UploadedOnServer), 0)

	// Simulate a transcode that is mid-flight: it has staged a source and is
	// holding the per-video lock (as BeginVideoProcessing does).
	if err := h.store.Put(context.Background(), "raw_files/"+videoID+".mp4", "video/mp4", strings.NewReader("source"), 6); err != nil {
		t.Fatalf("seed source: %v", err)
	}
	h.writeLocal("video/"+videoID+".mp4", "source")

	var wg sync.WaitGroup
	done := make(chan utils.DeleteResult, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		done <- utils.DeleteVideoForUser(context.Background(), h.db, h.store, videoID, h.userID)
	}()

	// While the delete is in flight, the video must already be unlisted and
	// Unservable via the liveness check.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		live, err := utils.VideoIsLive(context.Background(), h.db, videoID)
		if err != nil {
			t.Fatalf("liveness check: %v", err)
		}
		if !live {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	live, _ := utils.VideoIsLive(context.Background(), h.db, videoID)
	if live {
		t.Fatalf("video still live while delete in flight")
	}

	wg.Wait()
	result := <-done
	if result.Outcome != utils.DeleteCompleted {
		t.Fatalf("delete during transcode should complete, got %v (err=%v)", result.Outcome, result.Err)
	}
	if h.videoCount(videoID) != 1 {
		t.Fatalf("delete during transcode lost the tombstone")
	}
	_, flag, _ := h.videoRow(videoID)
	if flag != 1 {
		t.Fatalf("video not tombstoned after delete during transcode")
	}
	if h.store.Has("raw_files/" + videoID + ".mp4") {
		t.Fatalf("source object survived delete during transcode")
	}
	if h.localExists("video/" + videoID + ".mp4") {
		t.Fatalf("local source survived delete during transcode")
	}
}

func TestVideoIsLiveReflectsTombstone(t *testing.T) {
	h := newHarness(t)
	const videoID = "vid-live"
	h.createVideo(videoID, h.userID, int(types.ProcessingCompleted), 0)

	live, err := utils.VideoIsLive(context.Background(), h.db, videoID)
	if err != nil || !live {
		t.Fatalf("expected live video: err=%v live=%v", err, live)
	}

	if _, err := h.db.Exec(`UPDATE videos SET delete_flag=1 WHERE video_id=$1`, videoID); err != nil {
		t.Fatalf("tombstone: %v", err)
	}
	live, err = utils.VideoIsLive(context.Background(), h.db, videoID)
	if err != nil || live {
		t.Fatalf("expected tombstoned video to be not live: err=%v live=%v", err, live)
	}
}

func contains(haystack []string, needle string) bool {
	for _, item := range haystack {
		if item == needle {
			return true
		}
	}
	return false
}

var errTransient = &transientError{}

type transientError struct{}

func (e *transientError) Error() string { return "transient storage failure" }

var _ storage.ObjectStore = (*storage.MemoryObjectStore)(nil)
