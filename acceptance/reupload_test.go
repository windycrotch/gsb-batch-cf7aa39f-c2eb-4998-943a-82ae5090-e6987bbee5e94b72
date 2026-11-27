package acceptance

import (
	"context"
	"strings"
	"testing"

	"video-streaming-server/types"
	"video-streaming-server/utils"
)

// TestReuploadSameFileNameDoesNotServeOldContent models the reported bug: a user
// deletes a video whose HLS chunks leaked, then uploads a file with the same
// name. Because object keys are derived from a fresh UUID video ID, the new
// video can never resolve the old objects — and the old ones must be gone
// anyway.
func TestReuploadSameFileNameDoesNotServeOldContent(t *testing.T) {
	h := newHarness(t)

	const oldID = "vid-old-instance"
	h.createVideo(oldID, h.userID, int(types.ProcessingCompleted), 0)
	h.seedCompletedAssets(oldID)

	res := utils.DeleteVideoForUser(context.Background(), h.db, h.store, oldID, h.userID)
	if res.Outcome != utils.DeleteCompleted {
		t.Fatalf("delete old instance: %v (%v)", res.Outcome, res.Err)
	}

	// A new upload of the "same file" gets a different video ID and therefore a
	// disjoint key space.
	const newID = "vid-new-instance"
	h.createVideo(newID, h.userID, int(types.ProcessingCompleted), 0)
	h.seedCompletedAssets(newID)

	// The old instance's objects must not exist, so no stale read is possible.
	for _, key := range []string{
		"manifests/" + oldID + ".m3u8",
		"thumbnails/" + oldID + ".png",
		"raw_files/" + oldID + ".mp4",
	} {
		if h.store.Has(key) {
			t.Fatalf("stale object %q still resolvable after delete + reupload", key)
		}
	}

	// The new instance resolves normally and serves only its own content.
	live, err := utils.VideoIsLive(context.Background(), h.db, newID)
	if err != nil || !live {
		t.Fatalf("new upload not live: err=%v live=%v", err, live)
	}
	if !h.store.Has("manifests/" + newID + ".m3u8") {
		t.Fatalf("new upload missing its own manifest")
	}
	keys, err := h.store.List(context.Background(), "hls_chunks/"+oldID+"/")
	if err != nil {
		t.Fatalf("list old chunks: %v", err)
	}
	if len(keys) != 0 {
		t.Fatalf("old HLS chunks remain after delete: %v", keys)
	}
	// Sanity: the new instance's chunks are independent.
	newChunks, _ := h.store.List(context.Background(), "hls_chunks/"+newID+"/")
	if len(newChunks) == 0 {
		t.Fatalf("new upload has no chunks")
	}
	for _, key := range newChunks {
		if strings.Contains(key, oldID) {
			t.Fatalf("key space overlapped: %q", key)
		}
	}
}
