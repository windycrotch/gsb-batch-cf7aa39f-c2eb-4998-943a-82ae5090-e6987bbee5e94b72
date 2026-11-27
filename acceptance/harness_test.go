package acceptance

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"video-streaming-server/config"
	"video-streaming-server/database"
	"video-streaming-server/shared/logger"
	"video-streaming-server/storage"
	"video-streaming-server/utils"

	_ "github.com/lib/pq"
)

// testDBDSN is overridable so the suite can run against any local Postgres.
// The default matches the throwaway container used by the task's dev setup.
func testDBDSN() string {
	if dsn := os.Getenv("DEKHO_TEST_DATABASE_URL"); dsn != "" {
		return dsn
	}
	return "postgres://dekho:dekho@127.0.0.1:5433/dekho_test?sslmode=disable"
}

// harness wires a real Postgres database to an in-memory object store and a
// fake media pipeline, so the full lifecycle can run locally without S3 or
// ffmpeg while still exercising the real SQL and locking behaviour.
type harness struct {
	t       *testing.T
	db      *sql.DB
	store   *storage.MemoryObjectStore
	root    string
	userID  string
	otherID string
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	if logger.Log == nil {
		logger.Init(false)
	}

	root := t.TempDir()
	if config.AppConfig == nil {
		config.AppConfig = &config.Config{}
	}
	config.AppConfig.RootPath = root
	config.AppConfig.AppwriteBucketID = "test-bucket"
	config.AppConfig.FileSizeLimit = "104857600"
	config.AppConfig.JWTSecretKey = "acceptance-test-secret"

	db, err := sql.Open("postgres", testDBDSN())
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(20)
	if err := db.Ping(); err != nil {
		t.Fatalf("cannot reach test database at %s: %v (start a Postgres and set DEKHO_TEST_DATABASE_URL)", testDBDSN(), err)
	}
	// Route the request-authentication helper at this database.
	database.DB = db

	prepareSchema(t, db)

	for _, dir := range []string{"video", "hls_chunks", "manifests", "thumbnails"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatalf("create %s dir: %v", dir, err)
		}
	}

	store := storage.NewMemoryObjectStore()
	utils.SetObjectStore(store)
	utils.SetMediaCommand(fakeMediaCommand(t))
	t.Cleanup(func() {
		utils.SetObjectStore(nil)
		utils.SetMediaCommand(nil)
		database.DB = nil
		_ = db.Close()
	})

	h := &harness{t: t, db: db, store: store, root: root}
	h.userID = h.createUser("owner")
	h.otherID = h.createUser("stranger")
	return h
}

// prepareSchema creates the tables if missing. Tests operate on whatever schema
// the DSN's search_path selects and clean up only the rows they insert.
func prepareSchema(t *testing.T, db *sql.DB) {
	t.Helper()
	statements := []string{
		`CREATE TABLE IF NOT EXISTS users (
			id TEXT PRIMARY KEY,
			username TEXT UNIQUE NOT NULL,
			email TEXT UNIQUE,
			password_hash TEXT NOT NULL,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS videos (
			video_id TEXT PRIMARY KEY,
			title TEXT NOT NULL,
			description TEXT,
			upload_initiate_time TIMESTAMP,
			status SMALLINT CHECK (status IN (-1, 0, 1, 2)),
			upload_end_time TIMESTAMP,
			user_id TEXT,
			delete_flag SMALLINT CHECK (delete_flag IN (0, 1)),
			thumbnail TEXT,
			source_file_key TEXT,
			source_file_size BIGINT,
			source_upload_id TEXT,
			delete_started_at TIMESTAMP,
			delete_error TEXT
		)`,
	}
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("prepare schema: %v", err)
		}
	}
	// Bring a pre-existing videos table up to the current shape, mirroring the
	// 000008 migration.
	for _, statement := range []string{
		`ALTER TABLE videos ADD COLUMN IF NOT EXISTS delete_started_at TIMESTAMP`,
		`ALTER TABLE videos ADD COLUMN IF NOT EXISTS delete_error TEXT`,
		`ALTER TABLE videos ADD COLUMN IF NOT EXISTS thumbnail TEXT`,
		`ALTER TABLE videos ADD COLUMN IF NOT EXISTS source_file_key TEXT`,
		`ALTER TABLE videos ADD COLUMN IF NOT EXISTS source_file_size BIGINT`,
		`ALTER TABLE videos ADD COLUMN IF NOT EXISTS source_upload_id TEXT`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("upgrade schema: %v", err)
		}
	}
}

func (h *harness) createUser(label string) string {
	h.t.Helper()
	id := fmt.Sprintf("user-%s-%d", label, time.Now().UnixNano())
	if _, err := h.db.Exec(`INSERT INTO users (id, username, email, password_hash) VALUES ($1,$2,$3,$4)`,
		id, id, id+"@example.test", "x"); err != nil {
		h.t.Fatalf("create user: %v", err)
	}
	h.t.Cleanup(func() { _, _ = h.db.Exec(`DELETE FROM users WHERE id=$1`, id) })
	return id
}

// createVideo inserts a video row in whatever lifecycle state a test needs.
func (h *harness) createVideo(videoID, owner string, status int, deleteFlag int) {
	h.t.Helper()
	key := "raw_files/" + videoID + ".mp4"
	if _, err := h.db.Exec(`
		INSERT INTO videos (video_id,title,description,upload_initiate_time,status,user_id,delete_flag,source_file_key,source_file_size)
		VALUES ($1,$2,$3,NOW(),$4,$5,$6,$7,$8)
	`, videoID, "t-"+videoID, "d", status, owner, deleteFlag, key, 1024); err != nil {
		h.t.Fatalf("create video: %v", err)
	}
	h.t.Cleanup(func() { _, _ = h.db.Exec(`DELETE FROM videos WHERE video_id=$1`, videoID) })
}

// seedCompletedAssets puts a completed video's HLS output in both the object
// store and the local processing directories.
func (h *harness) seedCompletedAssets(videoID string) {
	h.t.Helper()
	ctx := context.Background()
	must := func(err error) {
		if err != nil {
			h.t.Fatalf("seed assets: %v", err)
		}
	}
	put := func(key, contentType, body string) {
		must(h.store.Put(ctx, key, contentType, strings.NewReader(body), int64(len(body))))
	}
	put("raw_files/"+videoID+".mp4", "video/mp4", "source")
	put("manifests/"+videoID+".m3u8", "application/vnd.apple.mpegurl", "#EXTM3U")
	put("thumbnails/"+videoID+".png", "image/png", "png")
	for _, seg := range []string{"seg0.ts", "seg1.ts"} {
		put("hls_chunks/"+videoID+"/"+seg, "video/MP2T", "ts")
	}
	// Local artifacts, including a staged source file and manifest.
	h.writeLocal(filepath.Join(h.root, "hls_chunks", videoID, "seg0.ts"), "ts")
	h.writeLocal(filepath.Join(h.root, "manifests", videoID+".m3u8"), "#EXTM3U")
	h.writeLocal(filepath.Join(h.root, "thumbnails", videoID+".png"), "png")
	h.writeLocal(filepath.Join(h.root, "video", videoID+".mp4"), "source")
}

func (h *harness) writeLocal(path, content string) {
	h.t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		h.t.Fatalf("mkdir for %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		h.t.Fatalf("write %s: %v", path, err)
	}
}

func (h *harness) videoRow(videoID string) (status int, deleteFlag int, err error) {
	err = h.db.QueryRow(`SELECT status,delete_flag FROM videos WHERE video_id=$1`, videoID).Scan(&status, &deleteFlag)
	return
}

func (h *harness) videoCount(videoID string) int {
	var n int
	if err := h.db.QueryRow(`SELECT COUNT(*) FROM videos WHERE video_id=$1`, videoID).Scan(&n); err != nil {
		h.t.Fatalf("count video: %v", err)
	}
	return n
}

// listedFor mirrors the GET /video query: live rows, non-pending, owned.
func (h *harness) listedFor(userID string) []string {
	rows, err := h.db.Query(`SELECT video_id FROM videos WHERE delete_flag=0 AND status<>0 AND user_id=$1`, userID)
	if err != nil {
		h.t.Fatalf("list videos: %v", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			h.t.Fatalf("scan list: %v", err)
		}
		ids = append(ids, id)
	}
	return ids
}

func (h *harness) localExists(rel string) bool {
	_, err := os.Stat(filepath.Join(h.root, filepath.FromSlash(rel)))
	return err == nil
}

// authCookie mints a valid auth_token cookie for the given user so HTTP handler
// tests can pass the same authentication the real server uses.
func (h *harness) authCookie(userID string) *http.Cookie {
	h.t.Helper()
	token, err := utils.GenerateJWT(userID, "test-"+userID)
	if err != nil {
		h.t.Fatalf("generate jwt: %v", err)
	}
	return &http.Cookie{Name: "auth_token", Value: token}
}

// newRequest builds a request carrying the auth cookie for userID.
func (h *harness) newRequest(method, target, userID string, body io.Reader) *http.Request {
	h.t.Helper()
	req := httptest.NewRequest(method, target, body)
	req.AddCookie(h.authCookie(userID))
	return req
}

// mustTmpFile creates the staged source file PostUploadProcessFile expects and
// registers its cleanup.
func mustTmpFile(t *testing.T, h *harness, videoID string) *os.File {
	t.Helper()
	path := filepath.Join(h.root, "video", videoID+".mp4")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir video dir: %v", err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create staged source: %v", err)
	}
	if _, err := f.WriteString("source"); err != nil {
		t.Fatalf("write staged source: %v", err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("rewind staged source: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

// fakeMediaCommand emulates ffmpeg/ffprobe well enough for the transcode path:
// ffprobe returns one h264/aac stream, thumbnail extraction writes a file, and
// segmentation writes two chunks plus a manifest.
func fakeMediaCommand(t *testing.T) func(ctx context.Context, name string, args ...string) ([]byte, error) {
	return func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		switch name {
		case "ffprobe":
			return []byte(`{"streams":[{"codec_name":"h264","codec_type":"video"},{"codec_name":"aac","codec_type":"audio"}],"format":{"filename":"x","duration":"4","bit_rate":"1","size":"1"}}`), nil
		case "ffmpeg":
			hasSegment := false
			var segmentList string
			for i, arg := range args {
				if arg == "segment" {
					hasSegment = true
				}
				if arg == "-segment_list" && i+1 < len(args) {
					segmentList = args[i+1]
				}
			}
			if !hasSegment {
				thumb := args[len(args)-1]
				if err := os.WriteFile(thumb, []byte("png"), 0o644); err != nil {
					return nil, err
				}
				return nil, nil
			}
			if hook := segmentHook(); hook != nil {
				if err := hook(ctx); err != nil {
					return nil, err
				}
			}
			segmentPattern := args[len(args)-1]
			for i := 0; i < 2; i++ {
				path := segmentPattern
				if idx := strings.LastIndex(path, "%d"); idx >= 0 {
					path = path[:idx] + fmt.Sprintf("%d", i) + path[idx+2:]
				}
				if err := os.WriteFile(path, []byte("ts"), 0o644); err != nil {
					return nil, err
				}
			}
			if segmentList != "" {
				manifest := "#EXTM3U\n#EXTINF:4.0,\nseg0.ts\n#EXTINF:4.0,\nseg1.ts\n"
				if err := os.WriteFile(segmentList, []byte(manifest), 0o644); err != nil {
					return nil, err
				}
			}
			return nil, nil
		}
		return nil, fmt.Errorf("unexpected command %q", name)
	}
}

// segmentHook lets an interleaving test run a callback in the middle of
// segmentation, i.e. while the transcode is genuinely mid-flight.
func segmentHook() func(ctx context.Context) error {
	segmentHookMu.Lock()
	defer segmentHookMu.Unlock()
	return currentSegmentHook
}

var (
	segmentHookMu      sync.Mutex
	currentSegmentHook func(ctx context.Context) error
)

// setSegmentHook installs a callback invoked once per segmentation run. Passing
// nil clears it.
func setSegmentHook(hook func(ctx context.Context) error) {
	segmentHookMu.Lock()
	currentSegmentHook = hook
	segmentHookMu.Unlock()
}
