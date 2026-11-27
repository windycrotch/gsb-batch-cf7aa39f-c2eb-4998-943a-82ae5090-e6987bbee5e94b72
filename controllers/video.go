package controllers

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"strings"
	"video-streaming-server/config"
	"video-streaming-server/shared/logger"
	"video-streaming-server/storage"
	"video-streaming-server/storagekeys"
	. "video-streaming-server/types"
	"video-streaming-server/utils"
)

// videoIDFromPath extracts the <id> from a /video/<id>[/] path, tolerating a
// trailing slash so routing and lookup agree on the identifier.
func videoIDFromPath(rawPath string) string {
	return strings.Trim(strings.TrimPrefix(rawPath, "/video/"), "/")
}

// @desc Get All Videos
// @route GET /video
func GetVideos(w http.ResponseWriter, r *http.Request, db *sql.DB) {
	user, err := utils.GetUserFromRequest(r)

	if err != nil {
		logger.Log.Warn("failed to get user from request", "error", err)
		utils.SendError(w, http.StatusUnauthorized, "Unauthorized")
		return
	}

	getUserVideosQuery, err := db.Prepare(`
		SELECT
			video_id,
			title,
			description,
			thumbnail,
			status
		FROM
			videos
		WHERE
			delete_flag=0
		AND
			status <> 0
		AND
			user_id=$1
		ORDER BY
			upload_initiate_time DESC;
	`)

	if err != nil {
		logger.Log.Error("failed to prepare query", "error", err)
		utils.SendError(w, http.StatusInternalServerError, "Internal Server Error")
		return
	}

	rows, err := getUserVideosQuery.Query(user.ID)

	if err != nil {
		logger.Log.Error("failed to execute query", "error", err)
		utils.SendError(w, http.StatusInternalServerError, "Internal Server Error")
		return
	}

	defer rows.Close()

	records := make([]VideoResponseType, 0)

	for rows.Next() {
		var id string
		var title string
		var description string
		var thumbnail sql.NullString
		var status VideoStatus

		err := rows.Scan(&id, &title, &description, &thumbnail, &status)

		if err != nil {
			logger.Log.Error("failed to scan row", "error", err)
			utils.SendError(w, http.StatusInternalServerError, "Internal Server Error")
			return
		}

		thumbValue := "../static/logo/android-chrome-192x192.png"
		if thumbnail.Valid && thumbnail.String != "" {
			thumbValue = thumbnail.String
		}

		record := VideoResponseType{
			ID:          id,
			Title:       title,
			Description: description,
			Thumbnail:   thumbValue,
			Status:      status,
		}

		records = append(records, record)
	}

	recordsJSON, err := json.Marshal(records)

	if err != nil {
		logger.Log.Error("failed to marshal records", "error", err)
		utils.SendError(w, http.StatusInternalServerError, "Internal Server Error")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(recordsJSON))
}

// @desc Get a Video
// @route GET /video/[id]
func GetVideo(w http.ResponseWriter, r *http.Request, db *sql.DB) {
	videoId := videoIDFromPath(r.URL.Path)

	user, err := utils.GetUserFromRequest(r)

	if err != nil {
		logger.Log.Error("failed to get user from request", "error", err)
		utils.SendError(w, http.StatusUnauthorized, "Unauthorized")
		return
	}

	detailsQuery, err := db.Prepare(`
		SELECT
			title, description
		FROM
			videos
		WHERE
			video_id=$1
		AND
			user_id=$2
		AND
			delete_flag=0;
	`)

	if err != nil {
		logger.Log.Error("failed to prepare query", "error", err)
		utils.SendError(w, http.StatusInternalServerError, "Internal Server Error")
		return
	}

	defer detailsQuery.Close()

	var title, description string
	err = detailsQuery.QueryRow(videoId, user.ID).Scan(&title, &description)

	if err != nil {
		if err == sql.ErrNoRows {
			logger.Log.Error("video not found", "videoId", videoId, "userId", user.ID)
			utils.SendError(w, http.StatusNotFound, "Video not found")
			return
		}
		logger.Log.Error("failed to query video details", "error", err, "videoId", videoId)
		utils.SendError(w, http.StatusInternalServerError, "Internal Server Error")
		return
	}

	videoDetails := &Video{
		ID:          videoId,
		Title:       title,
		Description: description,
	}
	videoDetailsJSON, err := json.Marshal(videoDetails)

	if err != nil {
		logger.Log.Error("failed to marshal response", "error", err)
		utils.SendError(w, http.StatusInternalServerError, "Internal Server Error")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(videoDetailsJSON))
}

// @desc Get Manifest File
// @route GET /video/[id]/stream
func ManifestFileHandler(w http.ResponseWriter, r *http.Request, db *sql.DB) {
	videoId := strings.Split(r.URL.Path[1:], "/")[1]
	live, err := utils.VideoIsLive(r.Context(), db, videoId)
	if err != nil {
		logger.Log.Error("failed to look up video before serving manifest", "video_id", videoId, "error", err)
		utils.SendError(w, http.StatusInternalServerError, "Unable to retrieve video manifest")
		return
	}
	if !live {
		utils.SendError(w, http.StatusNotFound, "Video not found")
		return
	}
	if r.URL.Query().Get("inline") == "1" {
		manifest, err := utils.GetManifestFile(w, videoId)
		if err != nil {
			logger.Log.Error("failed to retrieve HLS manifest", "video_id", videoId, "error", err)
			utils.SendError(w, http.StatusInternalServerError, "Unable to retrieve video manifest")
			return
		}
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		w.Header().Set("Cache-Control", "private, no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(manifest)
		return
	}
	url, err := storage.PresignGet(r.Context(), config.AppConfig.AppwriteBucketID, storagekeys.Manifest(videoId))
	if err != nil {
		logger.Log.Error("failed to presign HLS manifest", "video_id", videoId, "error", err)
		utils.SendError(w, http.StatusInternalServerError, "Unable to prepare video manifest")
		return
	}
	w.Header().Set("Cache-Control", "private, no-store")
	http.Redirect(w, r, url, http.StatusFound)
}

// @desc Get TS File
// @route GET /video/[id]/stream/[id].ts
func TSFileHandler(w http.ResponseWriter, r *http.Request, db *sql.DB) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) != 4 {
		utils.SendError(w, http.StatusNotFound, "Segment not found")
		return
	}
	videoID, segmentName := parts[1], parts[3]
	live, err := utils.VideoIsLive(r.Context(), db, videoID)
	if err != nil {
		logger.Log.Error("failed to look up video before serving segment", "video_id", videoID, "error", err)
		utils.SendError(w, http.StatusInternalServerError, "Unable to retrieve video segment")
		return
	}
	if !live {
		utils.SendError(w, http.StatusNotFound, "Segment not found")
		return
	}
	url, err := storage.PresignGet(r.Context(), config.AppConfig.AppwriteBucketID, storagekeys.HLSChunk(videoID, segmentName))
	if err != nil {
		logger.Log.Error("failed to presign HLS chunk", "video_id", videoID, "segment", segmentName, "error", err)
		utils.SendError(w, http.StatusInternalServerError, "Unable to prepare video segment")
		return
	}
	w.Header().Set("Cache-Control", "private, no-store")
	http.Redirect(w, r, url, http.StatusFound)
}

func ThumbnailHandler(w http.ResponseWriter, r *http.Request, db *sql.DB) {
	path := strings.TrimSuffix(r.URL.Path, "/")
	videoID := strings.TrimSuffix(strings.TrimPrefix(path, "/video/"), "/thumbnail")
	live, err := utils.VideoIsLive(r.Context(), db, videoID)
	if err != nil {
		logger.Log.Error("failed to look up video for thumbnail", "video_id", videoID, "error", err)
		utils.SendError(w, http.StatusInternalServerError, "Unable to retrieve thumbnail")
		return
	}
	if !live {
		utils.SendError(w, http.StatusNotFound, "Thumbnail not found")
		return
	}
	thumbnailURL, err := storage.PresignGet(r.Context(), config.AppConfig.AppwriteBucketID, storagekeys.Thumbnail(videoID))
	if err != nil {
		logger.Log.Error("failed to presign thumbnail", "video_id", videoID, "error", err)
		utils.SendError(w, http.StatusInternalServerError, "Unable to retrieve thumbnail")
		return
	}
	w.Header().Set("Cache-Control", "private, no-store")
	http.Redirect(w, r, thumbnailURL, http.StatusFound)
}

// @desc Update Video Details
// @route UPDATE
func UpdateHandler(w http.ResponseWriter, r *http.Request, db *sql.DB) {
	videoId := videoIDFromPath(r.URL.Path)
	user, err := utils.GetUserFromRequest(r)
	if err != nil {
		logger.Log.Error("failed to decode request body", "error", err)
		utils.SendError(w, http.StatusBadRequest, "Invalid Request Body")
		return
	}

	if videoId == "" {
		http.Error(w, "Missing 'id' query parameter", http.StatusBadRequest)
		return
	}

	var reqBody UpdateRequest
	err = json.NewDecoder(r.Body).Decode(&reqBody)
	if err != nil {
		logger.Log.Warn("failed to get user from request", "error", err)
		utils.SendError(w, http.StatusUnauthorized, "Unauthorized")
		return
	}

	query, err := db.Prepare(`
		UPDATE
			videos
		SET
			title=$1,
			description=$2
		WHERE
			video_id=$3
		AND
			user_id=$4
		AND
			delete_flag=0;
	`)

	if err != nil {
		logger.Log.Error("failed to prepare update query", "error", err)
		utils.SendError(w, http.StatusInternalServerError, "Internal Server Error")
		return
	}

	result, err := query.Exec(reqBody.Title, reqBody.Description, videoId, user.ID)

	if err != nil {
		logger.Log.Error("failed to execute update query", "error", err)
		utils.SendError(w, http.StatusInternalServerError, "Internal Server Error")
		return
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		logger.Log.Error("failed to get rows affected", "error", err)
		return
	}

	if rowsAffected == 0 {
		logger.Log.Info("video not found for update", "videoId", videoId, "userId", user.ID)
		utils.SendError(w, http.StatusNotFound, "Video not found")
		return
	}

	logger.Log.Info("video details updated", "videoId", videoId, "userId", user.ID)
	w.WriteHeader(http.StatusOK)
}

// @desc Delete the video
// @route DELETE /video/[id]
//
// The video is tombstoned before cleanup starts, so once this handler has
// accepted the request the video is no longer listed and no longer served by
// the manifest, chunk or thumbnail endpoints. Cleanup then runs synchronously
// under the same advisory lock as the transcode, so the response can report
// "fully deleted" separately from "tombstoned, retry the cleanup":
//
//   - 200: record tombstoned, every storage object and local artefact removed
//   - 409: record tombstoned, cleanup incomplete; repeat the same DELETE to retry
//   - 404: unknown video, or a video owned by a different user
func DeleteHandler(w http.ResponseWriter, r *http.Request, db *sql.DB) {
	videoId := videoIDFromPath(r.URL.Path)

	user, err := utils.GetUserFromRequest(r)
	if err != nil {
		logger.Log.Error("failed to get user from request for delete", "error", err)
		utils.SendError(w, http.StatusUnauthorized, "Unauthorized")
		return
	}
	if strings.TrimSpace(videoId) == "" {
		utils.SendError(w, http.StatusBadRequest, "Missing video id")
		return
	}

	store, err := utils.ObjectStore(r.Context())
	if err != nil {
		logger.Log.Error("failed to create object store for deletion", "video_id", videoId, "error", err)
		utils.SendError(w, http.StatusServiceUnavailable, "Error deleting video files")
		return
	}

	result := utils.DeleteVideoForUser(r.Context(), db, store, videoId, user.ID)
	switch result.Outcome {
	case utils.DeleteCompleted:
		writeJSON(w, http.StatusOK, map[string]string{"status": "deleted"})
	case utils.DeletePending:
		logger.Log.Warn("video deletion did not fully clean up; retry is safe", "video_id", videoId, "error", result.Err)
		writeJSON(w, http.StatusConflict, map[string]string{
			"status": "cleanup_incomplete",
			"error":  "Video was removed from your library but storage cleanup is incomplete; retry the delete request",
		})
	case utils.DeleteNotFound:
		utils.SendError(w, http.StatusNotFound, "Video not found")
	default:
		utils.SendError(w, http.StatusInternalServerError, "Internal Server Error")
	}
}

func writeJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(payload)
}
