package acceptance

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"video-streaming-server/controllers"
	"video-streaming-server/types"
)

// TestReadEndpointsStopServingDeletedVideo exercises the real HTTP handlers:
// once a delete completes, the listing, details, manifest, chunk and thumbnail
// endpoints must all stop resolving the video.
func TestReadEndpointsStopServingDeletedVideo(t *testing.T) {
	h := newHarness(t)
	const videoID = "vid-http-read"
	h.createVideo(videoID, h.userID, int(types.ProcessingCompleted), 0)
	h.seedCompletedAssets(videoID)

	// Before delete: listing and details resolve.
	listRec := httptest.NewRecorder()
	controllers.GetVideos(listRec, h.newRequest(http.MethodGet, "/video/", h.userID, nil), h.db)
	if listRec.Code != http.StatusOK {
		t.Fatalf("list before delete: code %d", listRec.Code)
	}
	if !strings.Contains(listRec.Body.String(), videoID) {
		t.Fatalf("list before delete missing video: %s", listRec.Body.String())
	}

	detailRec := httptest.NewRecorder()
	controllers.GetVideo(detailRec, h.newRequest(http.MethodGet, "/video/"+videoID, h.userID, nil), h.db)
	if detailRec.Code != http.StatusOK {
		t.Fatalf("details before delete: code %d", detailRec.Code)
	}

	// Perform the delete exactly as the handler does.
	delRec := httptest.NewRecorder()
	controllers.DeleteHandler(delRec, h.newRequest(http.MethodDelete, "/video/"+videoID, h.userID, nil), h.db)
	if delRec.Code != http.StatusOK {
		t.Fatalf("delete should return 200 for a fully cleaned video, got %d: %s", delRec.Code, delRec.Body.String())
	}

	// Listing no longer includes it.
	listRec = httptest.NewRecorder()
	controllers.GetVideos(listRec, h.newRequest(http.MethodGet, "/video/", h.userID, nil), h.db)
	if strings.Contains(listRec.Body.String(), videoID) {
		t.Fatalf("list still contains deleted video: %s", listRec.Body.String())
	}

	// Details 404.
	detailRec = httptest.NewRecorder()
	controllers.GetVideo(detailRec, h.newRequest(http.MethodGet, "/video/"+videoID, h.userID, nil), h.db)
	if detailRec.Code != http.StatusNotFound {
		t.Fatalf("details after delete: code %d, want 404", detailRec.Code)
	}

	// Inline manifest 404 (no storage redirect needed).
	manifestRec := httptest.NewRecorder()
	controllers.ManifestFileHandler(manifestRec, h.newRequest(http.MethodGet, "/video/"+videoID+"/stream/?inline=1", h.userID, nil), h.db)
	if manifestRec.Code != http.StatusNotFound {
		t.Fatalf("manifest after delete: code %d, want 404", manifestRec.Code)
	}

	// Segment 404.
	segRec := httptest.NewRecorder()
	controllers.TSFileHandler(segRec, h.newRequest(http.MethodGet, "/video/"+videoID+"/stream/seg0.ts", h.userID, nil), h.db)
	if segRec.Code != http.StatusNotFound {
		t.Fatalf("segment after delete: code %d, want 404", segRec.Code)
	}

	// Thumbnail 404.
	thumbRec := httptest.NewRecorder()
	controllers.ThumbnailHandler(thumbRec, h.newRequest(http.MethodGet, "/video/"+videoID+"/thumbnail", h.userID, nil), h.db)
	if thumbRec.Code != http.StatusNotFound {
		t.Fatalf("thumbnail after delete: code %d, want 404", thumbRec.Code)
	}
}

// TestDeleteHandlerStatusCodes locks in the contract the client relies on:
// 200 fully deleted, 409 cleanup incomplete (retry), 404 unknown/foreign.
func TestDeleteHandlerStatusCodes(t *testing.T) {
	h := newHarness(t)
	const videoID = "vid-http-codes"
	h.createVideo(videoID, h.userID, int(types.ProcessingCompleted), 0)
	h.seedCompletedAssets(videoID)

	h.store.FailDelete = func(key string) error {
		if key == "thumbnails/"+videoID+".png" {
			return errTransient
		}
		return nil
	}
	rec := httptest.NewRecorder()
	controllers.DeleteHandler(rec, h.newRequest(http.MethodDelete, "/video/"+videoID, h.userID, nil), h.db)
	if rec.Code != http.StatusConflict {
		t.Fatalf("first delete with cleanup failure: code %d, want 409 (%s)", rec.Code, rec.Body.String())
	}

	h.store.FailDelete = nil
	rec = httptest.NewRecorder()
	controllers.DeleteHandler(rec, h.newRequest(http.MethodDelete, "/video/"+videoID, h.userID, nil), h.db)
	if rec.Code != http.StatusOK {
		t.Fatalf("retry delete: code %d, want 200 (%s)", rec.Code, rec.Body.String())
	}

	// Unknown video.
	rec = httptest.NewRecorder()
	controllers.DeleteHandler(rec, h.newRequest(http.MethodDelete, "/video/no-such-video", h.userID, nil), h.db)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("delete unknown: code %d, want 404", rec.Code)
	}

	// Someone else's video.
	const otherVideo = "vid-http-foreign"
	h.createVideo(otherVideo, h.otherID, int(types.ProcessingCompleted), 0)
	h.seedCompletedAssets(otherVideo)
	rec = httptest.NewRecorder()
	controllers.DeleteHandler(rec, h.newRequest(http.MethodDelete, "/video/"+otherVideo, h.userID, nil), h.db)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("delete foreign video: code %d, want 404", rec.Code)
	}
	if _, flag, _ := h.videoRow(otherVideo); flag != 0 {
		t.Fatalf("foreign delete flipped delete_flag")
	}
}

// TestCompleteUploadRejectedAfterDelete verifies that an upload-complete request
// for an already deleted video is refused instead of resurrecting it.
func TestCompleteUploadRejectedAfterDelete(t *testing.T) {
	h := newHarness(t)
	const videoID = "vid-http-complete"
	h.createVideo(videoID, h.userID, int(types.UploadPending), 1)

	body := `{"parts":[{"part_number":1,"etag":"\"x\""}]}`
	rec := httptest.NewRecorder()
	controllers.CompleteVideoUpload(rec, h.newRequest(http.MethodPost, "/video/"+videoID+"/complete", h.userID, strings.NewReader(body)), h.db)
	if rec.Code != http.StatusGone {
		t.Fatalf("complete on deleted video: code %d, want 410 (%s)", rec.Code, rec.Body.String())
	}
	status, flag, err := h.videoRow(videoID)
	if err != nil {
		t.Fatalf("row should be intact: %v", err)
	}
	if status != int(types.UploadPending) || flag != 1 {
		t.Fatalf("complete resurrected/deleted-state changed: status=%d flag=%d", status, flag)
	}
	// No transcode was started, so no manifest/chunk objects exist.
	if keys, _ := h.store.List(nil, "hls_chunks/"+videoID+"/"); len(keys) != 0 {
		t.Fatalf("transcode started for a deleted video: %v", keys)
	}
}

// TestListResponseShape guards that deleted videos are absent from the JSON
// body, not merely filtered client-side.
func TestListResponseShape(t *testing.T) {
	h := newHarness(t)
	const kept = "vid-http-kept"
	const removed = "vid-http-removed"
	h.createVideo(kept, h.userID, int(types.ProcessingCompleted), 0)
	h.createVideo(removed, h.userID, int(types.ProcessingCompleted), 0)
	h.seedCompletedAssets(removed)

	rec := httptest.NewRecorder()
	controllers.DeleteHandler(rec, h.newRequest(http.MethodDelete, "/video/"+removed, h.userID, nil), h.db)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete: %d %s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	controllers.GetVideos(rec, h.newRequest(http.MethodGet, "/video/", h.userID, nil), h.db)
	var videos []types.VideoResponseType
	if err := json.Unmarshal(rec.Body.Bytes(), &videos); err != nil {
		t.Fatalf("decode list: %v (%s)", err, rec.Body.String())
	}
	var ids []string
	for _, v := range videos {
		ids = append(ids, v.ID)
	}
	if !contains(ids, kept) {
		t.Fatalf("list lost the kept video: %v", ids)
	}
	if contains(ids, removed) {
		t.Fatalf("list still contains deleted video: %v", ids)
	}
}

// TestDeleteAndReadTolerateTrailingSlash ensures routing and lookup agree when
// the client includes a trailing slash on /video/<id>/.
func TestDeleteAndReadTolerateTrailingSlash(t *testing.T) {
	h := newHarness(t)
	const videoID = "vid-slash"
	h.createVideo(videoID, h.userID, int(types.ProcessingCompleted), 0)
	h.seedCompletedAssets(videoID)

	rec := httptest.NewRecorder()
	controllers.GetVideo(rec, h.newRequest(http.MethodGet, "/video/"+videoID+"/", h.userID, nil), h.db)
	if rec.Code != http.StatusOK {
		t.Fatalf("details with trailing slash: code %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	controllers.DeleteHandler(rec, h.newRequest(http.MethodDelete, "/video/"+videoID+"/", h.userID, nil), h.db)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete with trailing slash: code %d (%s)", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	controllers.GetVideo(rec, h.newRequest(http.MethodGet, "/video/"+videoID+"/", h.userID, nil), h.db)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("details after delete (trailing slash): code %d, want 404", rec.Code)
	}
}
