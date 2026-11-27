package utils

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"video-streaming-server/config"
	"video-streaming-server/shared/logger"
	"video-streaming-server/storage"
	"video-streaming-server/storagekeys"
)

// DeleteOutcome describes how a delete request was resolved.
type DeleteOutcome int

const (
	// DeleteCompleted means the record is tombstoned and every storage object
	// and local processing artefact for the video has been removed.
	DeleteCompleted DeleteOutcome = iota
	// DeletePending means the record is tombstoned (and therefore no longer
	// visible through any read endpoint) but storage/local cleanup did not
	// finish. Calling delete again retries the cleanup and converges.
	DeletePending
	// DeleteNotFound means no video with that ID belongs to the caller.
	DeleteNotFound
)

const (
	deleteLockTimeout    = 2 * time.Minute
	deleteCleanupTimeout = 5 * time.Minute
)

// DeleteResult carries the outcome of a deletion attempt.
type DeleteResult struct {
	Outcome DeleteOutcome
	Err     error
}

// DeleteVideoForUser tombstones a video owned by userID and then synchronously
// reclaims everything it produced. It is safe to call repeatedly: a video that
// is already tombstoned is cleaned up again, and a video that was never owned
// by the caller is reported as not found without touching any data.
//
// The tombstone is written before the transcode advisory lock is taken so that
// the video disappears from every read path immediately, even while a transcode
// still holds the lock. Cleanup itself runs under the same advisory lock as the
// transcode, which guarantees it never observes a half-written HLS upload:
// either the transcode has finished (and its objects are swept) or it has been
// cancelled and rolled back (and its objects are swept).
func DeleteVideoForUser(ctx context.Context, db *sql.DB, store storage.ObjectStore, videoID, userID string) DeleteResult {
	deleteLogger := logger.Log.With("video_id", videoID, "user_id", userID)

	sourceKey, uploadID, tombstonedNow, err := tombstoneVideo(ctx, db, videoID, userID)
	if err != nil {
		deleteLogger.Error("failed to tombstone video", "error", err)
		return DeleteResult{Outcome: DeletePending, Err: err}
	}
	if !tombstonedNow {
		owned, err := videoOwnedBy(ctx, db, videoID, userID)
		if err != nil {
			deleteLogger.Error("failed to inspect video for deletion", "error", err)
			return DeleteResult{Outcome: DeletePending, Err: err}
		}
		if !owned {
			// Either the video does not exist, or it belongs to someone else.
			// Both are reported identically so ownership cannot be probed.
			return DeleteResult{Outcome: DeleteNotFound}
		}
		// Already tombstoned: retry the cleanup so repeated calls converge.
		var scanErr error
		sourceKey, uploadID, scanErr = readSourceKeys(ctx, db, videoID, userID)
		if scanErr != nil {
			deleteLogger.Error("failed to read source keys for retried deletion", "error", scanErr)
			return DeleteResult{Outcome: DeletePending, Err: scanErr}
		}
	}

	// Stop any in-flight transcode before taking the lock so it unwinds
	// promptly instead of running to completion.
	CancelVideoProcessing(videoID)

	lockCtx, cancel := context.WithTimeout(context.Background(), deleteLockTimeout)
	defer cancel()
	releaseLock, err := AcquireVideoLock(lockCtx, db, videoID)
	if err != nil {
		cleanupErr := fmt.Errorf("acquire video lock for deletion: %w", err)
		recordDeleteError(db, videoID, userID, cleanupErr)
		deleteLogger.Error("failed to coordinate deletion with transcode", "error", cleanupErr)
		return DeleteResult{Outcome: DeletePending, Err: cleanupErr}
	}
	defer releaseLock()

	// Cleanup gets its own bounded context so a slow storage backend cannot
	// hold the per-video lock indefinitely, while still not being cut short by
	// a client disconnect mid-request.
	sweepCtx, sweepCancel := context.WithTimeout(context.Background(), deleteCleanupTimeout)
	defer sweepCancel()

	var cleanupErrs []error
	if err := sweepVideoStorageObjects(sweepCtx, store, videoID, sourceKey, uploadID); err != nil {
		cleanupErrs = append(cleanupErrs, err)
	}
	if err := removeLocalVideoAssets(videoID, sourceKey); err != nil {
		cleanupErrs = append(cleanupErrs, err)
	}
	if len(cleanupErrs) > 0 {
		cleanupErr := errors.Join(cleanupErrs...)
		recordDeleteError(db, videoID, userID, cleanupErr)
		deleteLogger.Error("video cleanup was incomplete", "error", cleanupErr)
		return DeleteResult{Outcome: DeletePending, Err: cleanupErr}
	}

	if _, err := db.ExecContext(context.Background(), `
		UPDATE videos
		SET delete_flag=1, delete_error=NULL, delete_started_at=COALESCE(delete_started_at, NOW())
		WHERE video_id=$1 AND user_id=$2 AND delete_flag=1
	`, videoID, userID); err != nil {
		recordDeleteError(db, videoID, userID, err)
		deleteLogger.Error("failed to finalize deletion", "error", err)
		return DeleteResult{Outcome: DeletePending, Err: err}
	}

	deleteLogger.Info("video and its storage objects deleted")
	return DeleteResult{Outcome: DeleteCompleted}
}

// tombstoneVideo flips delete_flag from 0 to 1 for a video owned by userID and
// returns the storage keys needed for cleanup. tombstonedNow is false when the
// row was already tombstoned or not owned by the caller.
func tombstoneVideo(ctx context.Context, db *sql.DB, videoID, userID string) (sourceKey, uploadID string, tombstonedNow bool, err error) {
	var key, upload sql.NullString
	err = db.QueryRowContext(ctx, `
		UPDATE videos
		SET delete_flag=1,
			delete_started_at=COALESCE(delete_started_at, NOW()),
			delete_error=NULL
		WHERE video_id=$1 AND user_id=$2 AND delete_flag=0
		RETURNING source_file_key, source_upload_id
	`, videoID, userID).Scan(&key, &upload)
	if err == sql.ErrNoRows {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	return key.String, upload.String, true, nil
}

func videoOwnedBy(ctx context.Context, db *sql.DB, videoID, userID string) (owned bool, err error) {
	err = db.QueryRowContext(ctx, `SELECT true FROM videos WHERE video_id=$1 AND user_id=$2`, videoID, userID).Scan(&owned)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return owned, nil
}

func readSourceKeys(ctx context.Context, db *sql.DB, videoID, userID string) (sourceKey, uploadID string, err error) {
	var key, upload sql.NullString
	err = db.QueryRowContext(ctx, `SELECT source_file_key, source_upload_id FROM videos WHERE video_id=$1 AND user_id=$2`, videoID, userID).Scan(&key, &upload)
	if err != nil {
		return "", "", err
	}
	return key.String, upload.String, nil
}

func recordDeleteError(db *sql.DB, videoID, userID string, cause error) {
	message := ""
	if cause != nil {
		message = cause.Error()
	}
	if len(message) > 2000 {
		message = message[:2000]
	}
	if _, err := db.Exec(`
		UPDATE videos SET delete_error=$3 WHERE video_id=$1 AND user_id=$2 AND delete_flag=1
	`, videoID, userID, message); err != nil {
		logger.Log.Error("failed to record deletion error", "video_id", videoID, "error", err)
	}
}

// sweepVideoStorageObjects deletes the raw source, manifest, thumbnail, every
// HLS chunk and any unfinished multipart upload for a video. It then verifies
// that no object the API could serve is still present, so a caller can tell
// "fully deleted" apart from "retry needed".
func sweepVideoStorageObjects(ctx context.Context, store storage.ObjectStore, videoID, sourceKey, uploadID string) error {
	var errs []error
	if uploadID != "" && sourceKey != "" {
		if err := store.AbortMultipart(ctx, sourceKey, uploadID); err != nil {
			errs = append(errs, fmt.Errorf("abort multipart upload: %w", err))
		}
	}
	for _, key := range videoObjectKeys(videoID, sourceKey) {
		if err := store.Delete(ctx, key); err != nil {
			errs = append(errs, err)
		}
	}
	if err := storage.DeletePrefix(ctx, store, storagekeys.HLSChunkPrefix(videoID)); err != nil {
		errs = append(errs, fmt.Errorf("delete HLS chunks: %w", err))
	}
	// Verify the sweep actually converged. Deletes are idempotent, so a retry
	// of the same request is always safe.
	for _, key := range videoObjectKeys(videoID, sourceKey) {
		if err := assertObjectAbsent(ctx, store, key); err != nil {
			errs = append(errs, err)
		}
	}
	if keys, err := store.List(ctx, storagekeys.HLSChunkPrefix(videoID)); err != nil {
		errs = append(errs, fmt.Errorf("verify HLS chunks: %w", err))
	} else if len(keys) > 0 {
		errs = append(errs, fmt.Errorf("%d HLS chunk objects remain after deletion", len(keys)))
	}
	return errors.Join(errs...)
}

func videoObjectKeys(videoID, sourceKey string) []string {
	keys := make([]string, 0, 3)
	if sourceKey != "" {
		keys = append(keys, sourceKey)
	}
	return append(keys, storagekeys.Manifest(videoID), storagekeys.Thumbnail(videoID))
}

func assertObjectAbsent(ctx context.Context, store storage.ObjectStore, key string) error {
	keys, err := store.List(ctx, key)
	if err != nil {
		return fmt.Errorf("verify object %q: %w", key, err)
	}
	for _, candidate := range keys {
		if candidate == key {
			return fmt.Errorf("object %q still present after deletion", key)
		}
	}
	return nil
}

// deleteTranscodeObjects removes only the objects produced by transcoding
// (HLS chunks, manifest, thumbnail). The raw upload is owned by the upload path
// and is reclaimed by the delete path once the record is tombstoned.
func deleteTranscodeObjects(ctx context.Context, store storage.ObjectStore, videoID string) error {
	var errs []error
	if err := storage.DeletePrefix(ctx, store, storagekeys.HLSChunkPrefix(videoID)); err != nil {
		errs = append(errs, err)
	}
	for _, key := range []string{storagekeys.Manifest(videoID), storagekeys.Thumbnail(videoID)} {
		if err := store.Delete(ctx, key); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// rootOrDot returns the configured processing root, defaulting to the current
// directory when unset.
func rootOrDot() string {
	if config.AppConfig != nil && config.AppConfig.RootPath != "" {
		return config.AppConfig.RootPath
	}
	return "."
}

// LocalSourceDir is the directory downloaded sources are staged in. It is
// shared by the download, transcode and deletion paths so they agree on where
// a video's local artefacts live.
func LocalSourceDir() string {
	return filepath.Join(rootOrDot(), "video")
}

// LocalSourcePath resolves a staged source file for a server file name.
func LocalSourcePath(serverFileName string) string {
	return filepath.Join(LocalSourceDir(), filepath.Base(serverFileName))
}

// removeLocalVideoAssets removes every local artefact produced while handling a
// video: the downloaded source, HLS chunk directory, manifest and thumbnail.
// os.RemoveAll treats a missing path as success, which makes this safe to
// repeat and safe for a cancelled transcode that never created some of them.
func removeLocalVideoAssets(videoID, sourceKey string) error {
	root := rootOrDot()
	paths := []string{
		filepath.Join(root, storagekeys.HLSChunksFolder, videoID),
		filepath.Join(root, storagekeys.ManifestsFolder, videoID+".m3u8"),
		filepath.Join(root, storagekeys.ThumbnailsFolder, videoID+".png"),
	}
	if sourceKey != "" {
		paths = append(paths, LocalSourcePath(sourceKey))
	}
	var errs []error
	for _, path := range paths {
		if err := os.RemoveAll(path); err != nil && !os.IsNotExist(err) {
			errs = append(errs, fmt.Errorf("remove local asset %q: %w", path, err))
		}
	}
	return errors.Join(errs...)
}

// CleanupCancelledProcessing reclaims the local files and storage objects a
// transcode produced before it was cancelled. The raw source upload is left
// alone: when cancellation is caused by a delete request the delete path
// sweeps it as part of the same locked cleanup.
func CleanupCancelledProcessing(videoID, serverFileName string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	store, err := objectStoreFactory(ctx)
	if err != nil {
		logger.Log.Error("failed to create object store for cancelled transcode cleanup", "video_id", videoID, "error", err)
	} else if err := deleteTranscodeObjects(ctx, store, videoID); err != nil {
		logger.Log.Error("failed to remove storage objects for cancelled transcode", "video_id", videoID, "error", err)
	}
	if err := removeLocalProcessingArtifacts(videoID, serverFileName); err != nil {
		logger.Log.Error("failed to remove local artifacts for cancelled transcode", "video_id", videoID, "error", err)
	}
}

func removeLocalProcessingArtifacts(videoID, serverFileName string) error {
	root := rootOrDot()
	paths := []string{
		filepath.Join(root, storagekeys.HLSChunksFolder, videoID),
		filepath.Join(root, storagekeys.ManifestsFolder, videoID+".m3u8"),
		filepath.Join(root, storagekeys.ThumbnailsFolder, videoID+".png"),
	}
	if serverFileName != "" {
		paths = append(paths, LocalSourcePath(serverFileName))
	}
	var errs []error
	for _, path := range paths {
		if err := os.RemoveAll(path); err != nil && !os.IsNotExist(err) {
			errs = append(errs, fmt.Errorf("remove local artifact %q: %w", path, err))
		}
	}
	return errors.Join(errs...)
}

// VideoIsLive reports whether a video exists and has not been tombstoned. Read
// endpoints (manifest, chunks, details) use it to stop serving a video the
// moment its delete request has been accepted.
func VideoIsLive(ctx context.Context, db *sql.DB, videoID string) (bool, error) {
	var live bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM videos WHERE video_id=$1 AND delete_flag=0)`, videoID).Scan(&live)
	if err != nil {
		return false, err
	}
	return live, nil
}

// VideoBelongsTo reports whether a video exists, is live and is owned by userID.
func VideoBelongsTo(ctx context.Context, db *sql.DB, videoID, userID string) (bool, error) {
	if strings.TrimSpace(videoID) == "" {
		return false, nil
	}
	var owned bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM videos WHERE video_id=$1 AND user_id=$2 AND delete_flag=0)`, videoID, userID).Scan(&owned)
	if err != nil {
		return false, err
	}
	return owned, nil
}
