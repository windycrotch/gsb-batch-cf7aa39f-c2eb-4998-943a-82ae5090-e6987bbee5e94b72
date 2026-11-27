package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/hibiken/asynq"
	"go.uber.org/mock/gomock"

	"github.com/dionysia-dev/dionysia/internal/api"
	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/db"
	"github.com/dionysia-dev/dionysia/internal/db/model"
	"github.com/dionysia-dev/dionysia/internal/mocks"
	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingQueue is an in-memory queue.Client that records what the API
// enqueued.
type recordingQueue struct {
	mu    sync.Mutex
	tasks []*asynq.Task
	err   error
}

func (q *recordingQueue) Enqueue(task *asynq.Task, _ ...asynq.Option) (*asynq.TaskInfo, error) {
	if q.err != nil {
		return nil, q.err
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	q.tasks = append(q.tasks, task)

	return &asynq.TaskInfo{ID: fmt.Sprintf("%d", len(q.tasks)), Queue: "default"}, nil
}

func (q *recordingQueue) count() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	return len(q.tasks)
}

type noopOriginHandler struct{}

func (noopOriginHandler) Update(context.Context, service.Origin) error { return nil }

func (noopOriginHandler) Get(context.Context, uuid.UUID) (service.Origin, error) {
	return service.Origin{}, nil
}

// newTestRouter builds the real API router with real service handlers, a
// mocked store and an in-memory queue.
func newTestRouter(t *testing.T) (*gin.Engine, *recordingQueue, *mocks.MockInputStore, *service.Manager) {
	t.Helper()

	gin.SetMode(gin.TestMode)

	ctrl := gomock.NewController(t)
	t.Cleanup(ctrl.Finish)

	store := mocks.NewMockInputStore(ctrl)
	queue := &recordingQueue{}
	cfg := &config.Config{PlayoutPath: t.TempDir()}
	manager := service.NewMemoryManager(cfg.PlayoutPath, "")

	router := api.New(store, service.NewNotificationHandlerWithManager(queue, store, cfg, manager), noopOriginHandler{}, manager)

	return router, queue, store, manager
}

func doRequest(t *testing.T, router *gin.Engine, method, target string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(method, target, nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	return rec
}

func decodeSuccess(t *testing.T, rec *httptest.ResponseRecorder) api.SuccessResponse {
	t.Helper()

	var body api.SuccessResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))

	return body
}

func TestEnqueuePackagingCreated(t *testing.T) {
	router, queue, store, _ := newTestRouter(t)

	id := uuid.New()
	store.EXPECT().GetInput(gomock.Any(), id).Return(model.Input{ID: id, Name: "n", Format: "rtmp"}, nil).Times(1)

	rec := doRequest(t, router, http.MethodPost, "/api/v1/notifications/package?id="+id.String())

	assert.Equal(t, http.StatusCreated, rec.Code)
	assert.Equal(t, 1, queue.count())
}

func TestEnqueuePackagingDuplicateReturnsAccepted(t *testing.T) {
	router, queue, store, _ := newTestRouter(t)

	id := uuid.New()
	store.EXPECT().GetInput(gomock.Any(), id).
		Return(model.Input{ID: id, Name: "n", Format: "rtmp"}, nil).Times(2)

	first := doRequest(t, router, http.MethodPost, "/api/v1/notifications/package?id="+id.String())
	second := doRequest(t, router, http.MethodPost, "/api/v1/notifications/package?id="+id.String())

	assert.Equal(t, http.StatusCreated, first.Code)
	// A merged request is not a new job: 202 makes that explicit.
	assert.Equal(t, http.StatusAccepted, second.Code)
	assert.Equal(t, 1, queue.count(), "a duplicate request must not enqueue a second task")
}

func TestEnqueuePackagingInvalidUUID(t *testing.T) {
	router, queue, _, _ := newTestRouter(t)

	rec := doRequest(t, router, http.MethodPost, "/api/v1/notifications/package?id=not-a-uuid")

	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Equal(t, 0, queue.count())
}

func TestEnqueuePackagingMissingInput(t *testing.T) {
	router, queue, store, _ := newTestRouter(t)

	id := uuid.New()
	store.EXPECT().GetInput(gomock.Any(), id).Return(model.Input{}, errors.New("missing")).Times(1)

	rec := doRequest(t, router, http.MethodPost, "/api/v1/notifications/package?id="+id.String())

	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Equal(t, 0, queue.count())
}

// TestEnqueuePackagingQueueFailureIsNotSuccess is the key contract: a 201 must
// only be returned when the task was reliably accepted.
func TestEnqueuePackagingQueueFailureIsNotSuccess(t *testing.T) {
	router, queue, store, _ := newTestRouter(t)

	queue.err = errors.New("redis unavailable")

	id := uuid.New()
	store.EXPECT().GetInput(gomock.Any(), id).Return(model.Input{ID: id, Name: "n", Format: "rtmp"}, nil).Times(1)

	rec := doRequest(t, router, http.MethodPost, "/api/v1/notifications/package?id="+id.String())

	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.NotEqual(t, http.StatusCreated, rec.Code)
}

func TestGetPackagingStatus(t *testing.T) {
	router, queue, store, manager := newTestRouter(t)

	id := uuid.New()
	store.EXPECT().GetInput(gomock.Any(), id).Return(model.Input{ID: id, Name: "n", Format: "rtmp"}, nil).Times(1)

	require.Equal(t, http.StatusCreated, doRequest(t, router, http.MethodPost,
		"/api/v1/notifications/package?id="+id.String()).Code)
	assert.Equal(t, 1, queue.count())

	rec := doRequest(t, router, http.MethodGet, "/api/v1/notifications/package/"+id.String())
	require.Equal(t, http.StatusOK, rec.Code)

	body := decodeSuccess(t, rec)
	data, ok := body.Data.(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "pending", data["status"])

	// Sanity check that the endpoint reflects the shared state.
	status, _, err := manager.Status(context.Background(), id)
	require.NoError(t, err)
	assert.Equal(t, "pending", string(status))
}

func TestCreateInputStillWorks(t *testing.T) {
	router, _, store, _ := newTestRouter(t)

	store.EXPECT().CreateInput(gomock.Any(), gomock.Any()).Return(nil).Times(1)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/inputs",
		stringReader(`{"name":"big buck bunny","format":"rtmp"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusCreated, rec.Code)
}

func TestGetInputStillWorks(t *testing.T) {
	router, _, store, _ := newTestRouter(t)

	id := uuid.New()
	store.EXPECT().GetInput(gomock.Any(), id).Return(model.Input{ID: id, Name: "n", Format: "rtmp"}, nil).Times(1)

	rec := doRequest(t, router, http.MethodGet, "/api/v1/inputs/"+id.String())

	assert.Equal(t, http.StatusOK, rec.Code)
}

func TestDeleteInputStillWorks(t *testing.T) {
	router, _, store, _ := newTestRouter(t)

	id := uuid.New()
	store.EXPECT().DeleteInput(gomock.Any(), id).Return(nil).Times(1)

	rec := doRequest(t, router, http.MethodDelete, "/api/v1/inputs/"+id.String())

	assert.Equal(t, http.StatusOK, rec.Code)
}

func TestAuthenticateStillWorks(t *testing.T) {
	router, _, store, _ := newTestRouter(t)

	id := uuid.New()
	store.EXPECT().GetInput(gomock.Any(), id).Return(model.Input{ID: id}, nil).Times(1)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/inputs/auth",
		stringReader(`{"path":"`+id.String()+`","action":"publish"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
}

func TestAuthenticateUnknownInputStillRejected(t *testing.T) {
	router, _, store, _ := newTestRouter(t)

	id := uuid.New()
	store.EXPECT().GetInput(gomock.Any(), id).Return(model.Input{}, db.ErrNotFound).Times(1)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/inputs/auth",
		stringReader(`{"path":"`+id.String()+`","action":"publish"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusBadRequest, rec.Code)
}

// stringReader avoids importing strings in the middle of the file.
func stringReader(s string) *stringReaderT {
	return &stringReaderT{s: s}
}

type stringReaderT struct {
	s string
	i int
}

func (r *stringReaderT) Read(p []byte) (int, error) {
	if r.i >= len(r.s) {
		return 0, io.EOF
	}

	n := copy(p, r.s[r.i:])
	r.i += n

	return n, nil
}
