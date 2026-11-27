package service_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hibiken/asynq"
	"go.uber.org/mock/gomock"

	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/db/model"
	"github.com/dionysia-dev/dionysia/internal/mocks"
	"github.com/dionysia-dev/dionysia/internal/packaging"
	"github.com/dionysia-dev/dionysia/internal/service"
	taskrunner "github.com/dionysia-dev/dionysia/internal/task"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/fx"
)

// ---------------------------------------------------------------------------
// Fake packager
//
// The fake packager is the test binary itself. TestMain intercepts the special
// invocation (before the testing flag parser runs) and behaves like gpac: it
// writes a playlist and segments in the directory passed to -o, can fail, or
// can hang until the parent kills it. This exercises the real command builder
// and the real os/exec path (including context cancellation), which is what the
// acceptance criteria ask for: the notification API, the task handler and the
// input deletion entry point all run through their real code.
// ---------------------------------------------------------------------------

const (
	fakeModeEnv    = "DIONYSIA_FAKE_GPAC_MODE"
	fakeLogEnv     = "DIONYSIA_FAKE_GPAC_LOG"
	fakeStartedEnv = "DIONYSIA_FAKE_GPAC_STARTED"

	fakeModeSuccess = "success"
	fakeModeFail    = "fail"
	fakeModeHang    = "hang"
)

func TestMain(m *testing.M) {
	if mode := os.Getenv(fakeModeEnv); mode != "" {
		os.Exit(runFakePackager(mode))

		return
	}

	os.Exit(m.Run())
}

func runFakePackager(mode string) int {
	args := os.Args[1:]

	outputDir := ""
	for i, arg := range args {
		if arg == "-o" && i+1 < len(args) {
			// The -o spec is <dir>/index.m3u8:segdur=3:...
			// Split on the gpac option separator, not on ":", so Windows drive
			// letters survive.
			spec := args[i+1]
			if idx := strings.Index(spec, ":segdur="); idx >= 0 {
				spec = spec[:idx]
			}

			outputDir = filepath.Dir(spec)
		}
	}

	if logPath := os.Getenv(fakeLogEnv); logPath != "" {
		file, err := os.OpenFile(logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err == nil {
			_, _ = fmt.Fprintln(file, "invoked")
			_ = file.Close()
		}
	}

	if outputDir == "" {
		return 2
	}

	// Simulate gpac writing the playlist and the first segments.
	writeErr := os.WriteFile(filepath.Join(outputDir, "index.m3u8"), []byte("#EXTM3U\n"), 0o600)
	if writeErr != nil {
		return 2
	}

	_ = os.WriteFile(filepath.Join(outputDir, "segment_00001.ts"), []byte("partial"), 0o600)

	switch mode {
	case fakeModeFail:
		return 1
	case fakeModeHang:
		if started := os.Getenv(fakeStartedEnv); started != "" {
			_ = os.WriteFile(started, []byte("started"), 0o600)
		}

		// Block until the parent cancels the context and kills this process.
		time.Sleep(2 * time.Minute)

		return 0
	default:
		_ = os.WriteFile(filepath.Join(outputDir, "segment_00002.ts"), []byte("segment"), 0o600)

		return 0
	}
}

// fakeMode configures the fake packager for one test.
type fakeMode struct {
	mode string
}

// ---------------------------------------------------------------------------
// In-memory queue
// ---------------------------------------------------------------------------

// memoryQueue is an in-memory queue.Client. Tasks are executed by RunAll, which
// invokes the real packaging handler.
type memoryQueue struct {
	mu        sync.Mutex
	tasks     []*asynq.Task
	onEnqueue func(*asynq.Task) error
	enqueued  int
}

func (q *memoryQueue) Enqueue(task *asynq.Task, _ ...asynq.Option) (*asynq.TaskInfo, error) {
	if q.onEnqueue != nil {
		if err := q.onEnqueue(task); err != nil {
			return nil, err
		}
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	q.tasks = append(q.tasks, task)
	q.enqueued++

	return &asynq.TaskInfo{ID: fmt.Sprintf("%d", q.enqueued), Queue: "default"}, nil
}

func (q *memoryQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	return len(q.tasks)
}

func (q *memoryQueue) Enqueued() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.enqueued
}

// Take returns the queued tasks and empties the queue.
func (q *memoryQueue) Take() []*asynq.Task {
	q.mu.Lock()
	defer q.mu.Unlock()

	tasks := q.tasks
	q.tasks = nil

	return tasks
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

type harness struct {
	t       *testing.T
	manager *service.Manager
	queue   *memoryQueue
	store   *mocks.MockInputStore
	notify  service.NotificationHandler
	inputs  service.InputHandler
	playout string
	logPath string
	started string
}

// newHarness wires the real notification handler, input handler and packaging
// manager together, with a fake packager and an in-memory queue.
func newHarness(t *testing.T, mode string) *harness {
	t.Helper()

	dir := t.TempDir()
	playout := filepath.Join(dir, "playout")
	require.NoError(t, os.MkdirAll(playout, 0o750))

	logPath := filepath.Join(dir, "invocations.log")
	started := filepath.Join(dir, "started")

	t.Setenv(fakeModeEnv, mode)
	t.Setenv(fakeLogEnv, logPath)
	t.Setenv(fakeStartedEnv, started)

	// The test binary doubles as the packager executable.
	self, err := os.Executable()
	require.NoError(t, err)

	state := packaging.NewMemoryState()
	registry := packaging.NewRegistry()
	manager := service.NewManager(playout, self, state, registry)
	manager.SetTimings(400*time.Millisecond, 25*time.Millisecond)

	ctrl := gomock.NewController(t)
	t.Cleanup(ctrl.Finish)

	store := mocks.NewMockInputStore(ctrl)
	queue := &memoryQueue{}
	cfg := &config.Config{PlayoutPath: playout}

	return &harness{
		t:       t,
		manager: manager,
		queue:   queue,
		store:   store,
		notify:  service.NewNotificationHandlerWithManager(queue, store, cfg, manager),
		inputs:  service.NewInputHandlerWithManager(store, manager),
		playout: playout,
		logPath: logPath,
		started: started,
	}
}

func (h *harness) expectGetInput(id uuid.UUID, times int) {
	h.store.EXPECT().GetInput(gomock.Any(), id).
		Return(model.Input{ID: id, Name: "test", Format: "rtmp"}, nil).
		Times(times)
}

func (h *harness) invocationCount() int {
	h.t.Helper()

	content, err := os.ReadFile(h.logPath)
	if errors.Is(err, os.ErrNotExist) {
		return 0
	}

	require.NoError(h.t, err)

	return strings.Count(string(content), "invoked")
}

func (h *harness) outputDir(id uuid.UUID) string {
	return filepath.Join(h.playout, id.String())
}

func (h *harness) dirEntries(id uuid.UUID) []string {
	h.t.Helper()

	entries, err := os.ReadDir(h.outputDir(id))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}

	require.NoError(h.t, err)

	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}

	return names
}

func (h *harness) waitForStart() {
	h.t.Helper()

	require.Eventually(h.t, func() bool {
		_, err := os.Stat(h.started)

		return err == nil
	}, 10*time.Second, 10*time.Millisecond, "fake packager did not start")
}

// ---------------------------------------------------------------------------
// Scenario 1: a single packaging run succeeds
// ---------------------------------------------------------------------------

func TestPackagingSingleRunSucceeds(t *testing.T) {
	h := newHarness(t, fakeModeSuccess)

	id := uuid.New()
	h.expectGetInput(id, 1)

	require.NoError(t, h.notify.PackageStream(context.Background(), id))
	require.Equal(t, 1, h.queue.Len())

	errs := h.runQueued()
	require.Len(t, errs, 1)
	require.NoError(t, errs[0])

	assert.Equal(t, 1, h.invocationCount())
	assert.Contains(t, h.dirEntries(id), "index.m3u8")

	status, _, err := h.manager.Status(context.Background(), id)
	require.NoError(t, err)
	assert.Equal(t, packaging.StatusSucceeded, status)
}

func (h *harness) runQueued() []error {
	tasks := h.queue.Take()
	errs := make([]error, 0, len(tasks))

	for _, task := range tasks {
		errs = append(errs, h.manager.ExecuteTask(context.Background(), task))
	}

	return errs
}

// ---------------------------------------------------------------------------
// Scenario 2: duplicate requests never produce a second concurrent job
// ---------------------------------------------------------------------------

func TestPackagingDuplicateRequestIsMerged(t *testing.T) {
	h := newHarness(t, fakeModeSuccess)

	id := uuid.New()
	h.expectGetInput(id, 3)

	require.NoError(t, h.notify.PackageStream(context.Background(), id))
	require.ErrorIs(t, h.notify.PackageStream(context.Background(), id), service.ErrPackagingInProgress)
	require.ErrorIs(t, h.notify.PackageStream(context.Background(), id), service.ErrPackagingInProgress)

	// Only the accepted request produced a task.
	assert.Equal(t, 1, h.queue.Enqueued())

	require.NoError(t, h.runQueued()[0])
	assert.Equal(t, 1, h.invocationCount())

	// Once the job finished, a new request is accepted again.
	h.expectGetInput(id, 1)
	require.NoError(t, h.notify.PackageStream(context.Background(), id))
	assert.Equal(t, 2, h.queue.Enqueued())

	require.NoError(t, h.runQueued()[0])
	assert.Equal(t, 2, h.invocationCount())
}

// TestPackagingConcurrentTasksDoNotBothWrite covers the race where two tasks
// were already queued (for instance by retries of an older deployment): only
// one of them may run the packager for a given output directory at a time.
func TestPackagingConcurrentTasksDoNotBothWrite(t *testing.T) {
	h := newHarness(t, fakeModeHang)

	id := uuid.New()

	first, err := service.NewPackageTask(id, service.Input{ID: id}, &config.Config{PlayoutPath: h.playout})
	require.NoError(t, err)
	second, err := service.NewPackageTask(id, service.Input{ID: id}, &config.Config{PlayoutPath: h.playout})
	require.NoError(t, err)

	firstErr := make(chan error, 1)
	go func() { firstErr <- h.manager.ExecuteTask(context.Background(), first) }()

	h.waitForStart()

	// The second task must merge into the running one instead of starting a
	// second packager on the same directory.
	assert.NoError(t, h.manager.ExecuteTask(context.Background(), second))
	assert.Equal(t, 1, h.invocationCount())

	// Stop the in-flight job and wait for its cleanup.
	h.manager.Registry().CancelAll(service.ErrPackagingInterrupted)

	require.ErrorIs(t, <-firstErr, service.ErrPackagingInterrupted)
	assert.Empty(t, h.dirEntries(id), "partial output must be removed after an interrupted job")
}

// ---------------------------------------------------------------------------
// Scenario 3: execution failures are observable and never reported as success
// ---------------------------------------------------------------------------

func TestPackagingFailureIsObservable(t *testing.T) {
	h := newHarness(t, fakeModeFail)

	id := uuid.New()
	h.expectGetInput(id, 1)

	require.NoError(t, h.notify.PackageStream(context.Background(), id))

	errs := h.runQueued()
	require.Len(t, errs, 1)
	require.Error(t, errs[0], "a failed packaging run must surface as an error")

	status, detail, err := h.manager.Status(context.Background(), id)
	require.NoError(t, err)
	assert.Equal(t, packaging.StatusFailed, status)
	assert.NotEmpty(t, detail)

	// Partial output is removed so a retry starts clean and viewers never see a
	// half-written playlist.
	assert.Empty(t, h.dirEntries(id))

	// The admission was released, so an operator retry creates a new task.
	h.expectGetInput(id, 1)
	require.NoError(t, h.notify.PackageStream(context.Background(), id))
	assert.Equal(t, 2, h.queue.Enqueued())
}

func TestPackagingStatusOfUnknownInputIsEmpty(t *testing.T) {
	h := newHarness(t, fakeModeSuccess)

	status, _, err := h.manager.Status(context.Background(), uuid.New())
	require.NoError(t, err)
	assert.Equal(t, packaging.Status(""), status)
}

// ---------------------------------------------------------------------------
// Scenario 4: deletion interleaved with execution
// ---------------------------------------------------------------------------

// TestPackagingDeleteBeforeExecution: a task queued before the deletion must
// not start the packager.
func TestPackagingDeleteBeforeExecution(t *testing.T) {
	h := newHarness(t, fakeModeSuccess)

	id := uuid.New()
	h.expectGetInput(id, 1)
	h.store.EXPECT().DeleteInput(gomock.Any(), id).Return(nil).Times(1)

	require.NoError(t, h.notify.PackageStream(context.Background(), id))
	require.Equal(t, 1, h.queue.Len())

	require.NoError(t, h.inputs.DeleteInput(context.Background(), id))

	require.NoError(t, h.runQueued()[0])

	assert.Equal(t, 0, h.invocationCount(), "a task queued before deletion must not run the packager")
	assert.Empty(t, h.dirEntries(id))
}

// TestPackagingDeleteDuringExecution: a running task must stop and its output
// directory must be removed.
func TestPackagingDeleteDuringExecution(t *testing.T) {
	h := newHarness(t, fakeModeHang)

	id := uuid.New()
	h.store.EXPECT().DeleteInput(gomock.Any(), id).Return(nil).Times(1)

	task, err := service.NewPackageTask(id, service.Input{ID: id}, &config.Config{PlayoutPath: h.playout})
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- h.manager.ExecuteTask(context.Background(), task) }()

	h.waitForStart()

	require.NoError(t, h.inputs.DeleteInput(context.Background(), id))

	select {
	case err := <-done:
		// The task either reports the interruption or completes as a no-op; what
		// matters is that it stopped and the directory is gone.
		_ = err
	case <-time.After(10 * time.Second):
		t.Fatal("packaging task did not stop after the input was deleted")
	}

	require.Eventually(t, func() bool {
		return len(h.dirEntries(id)) == 0
	}, 5*time.Second, 10*time.Millisecond, "output directory must be removed after deletion")
}

// TestPackagingDeleteDuringExecutionWithHangingChild checks that deletion does
// not wait for the packager process to finish on its own: the child is killed
// through the canceled context.
func TestPackagingDeleteDuringExecutionKillsPackager(t *testing.T) {
	h := newHarness(t, fakeModeHang)

	id := uuid.New()
	h.store.EXPECT().DeleteInput(gomock.Any(), id).Return(nil).Times(1)

	task, err := service.NewPackageTask(id, service.Input{ID: id}, &config.Config{PlayoutPath: h.playout})
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- h.manager.ExecuteTask(context.Background(), task) }()

	h.waitForStart()

	start := time.Now()
	require.NoError(t, h.inputs.DeleteInput(context.Background(), id))

	select {
	case <-done:
		assert.Less(t, time.Since(start), 10*time.Second)
	case <-time.After(10 * time.Second):
		t.Fatal("packaging task was not interrupted by the deletion")
	}

	assert.Empty(t, h.dirEntries(id))
}

// TestPackagingDeleteRejectsNewRequests: after deletion, packaging requests for
// that input must not create tasks.
func TestPackagingDeleteRejectsNewRequests(t *testing.T) {
	h := newHarness(t, fakeModeSuccess)

	id := uuid.New()
	h.expectGetInput(id, 1)
	h.store.EXPECT().DeleteInput(gomock.Any(), id).Return(nil).Times(1)

	require.NoError(t, h.inputs.DeleteInput(context.Background(), id))

	err := h.notify.PackageStream(context.Background(), id)
	require.ErrorIs(t, err, service.ErrInputDeleted)
	assert.Equal(t, 0, h.queue.Enqueued())
}

// ---------------------------------------------------------------------------
// Scenario 5: shutdown leaves no half-written output behind
// ---------------------------------------------------------------------------

func TestPackagingShutdownCleansPartialOutput(t *testing.T) {
	h := newHarness(t, fakeModeHang)

	id := uuid.New()

	task, err := service.NewPackageTask(id, service.Input{ID: id}, &config.Config{PlayoutPath: h.playout})
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- h.manager.ExecuteTask(context.Background(), task) }()

	h.waitForStart()

	// InterruptAll is what the worker lifecycle runs on shutdown.
	require.NoError(t, h.manager.InterruptAll(context.Background()))

	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("packaging task did not stop during shutdown")
	}

	assert.Empty(t, h.dirEntries(id), "shutdown must not leave partial output")
}

// TestPackagingShutdownLeavesRetryableTask: the interrupted task is reported as
// failed so asynq retries it instead of silently dropping it.
func TestPackagingShutdownLeavesRetryableState(t *testing.T) {
	h := newHarness(t, fakeModeHang)

	id := uuid.New()

	task, err := service.NewPackageTask(id, service.Input{ID: id}, &config.Config{PlayoutPath: h.playout})
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- h.manager.ExecuteTask(context.Background(), task) }()

	h.waitForStart()

	require.NoError(t, h.manager.InterruptAll(context.Background()))

	taskErr := <-done
	require.ErrorIs(t, taskErr, service.ErrPackagingInterrupted,
		"the handler must return an error so asynq retries the task")

	status, _, err := h.manager.Status(context.Background(), id)
	require.NoError(t, err)
	assert.Equal(t, packaging.StatusFailed, status)
}

// TestPackagingDeleteFailureKeepsPackagingWorking: when the DB deletion fails,
// the tombstone must be rolled back so packaging is not blocked forever.
func TestPackagingDeleteFailureKeepsPackagingWorking(t *testing.T) {
	h := newHarness(t, fakeModeSuccess)

	id := uuid.New()
	h.store.EXPECT().DeleteInput(gomock.Any(), id).Return(errors.New("db down")).Times(1)

	err := h.inputs.DeleteInput(context.Background(), id)
	require.Error(t, err)

	h.expectGetInput(id, 1)
	require.NoError(t, h.notify.PackageStream(context.Background(), id))
	require.Equal(t, 1, h.queue.Enqueued())

	require.NoError(t, h.runQueued()[0])
	assert.Equal(t, packaging.StatusSucceeded, mustStatus(t, h, id))
}

func mustStatus(t *testing.T, h *harness, id uuid.UUID) packaging.Status {
	t.Helper()

	status, _, err := h.manager.Status(context.Background(), id)
	require.NoError(t, err)

	return status
}

// ---------------------------------------------------------------------------
// Scenario 6: the API entry points keep their existing contracts
// ---------------------------------------------------------------------------

func TestPackagingNotificationStillRequiresAnExistingInput(t *testing.T) {
	h := newHarness(t, fakeModeSuccess)

	id := uuid.New()
	h.store.EXPECT().GetInput(gomock.Any(), id).Return(model.Input{}, errors.New("not found")).Times(1)

	err := h.notify.PackageStream(context.Background(), id)

	require.Error(t, err)
	assert.Equal(t, 0, h.queue.Enqueued())
}

func (h *harness) assertOutputContains(id uuid.UUID, name string) {
	h.t.Helper()

	assert.Contains(h.t, h.dirEntries(id), name)
}

// ---------------------------------------------------------------------------
// Scenario 5b: the real worker lifecycle (task.Run) cleans partial output
// ---------------------------------------------------------------------------

// fakeLifecycle captures the hooks registered by task.Run so the real shutdown
// path can be driven without starting a queue connection.
type fakeLifecycle struct {
	hooks []fx.Hook
}

func (l *fakeLifecycle) Append(h fx.Hook) { l.hooks = append(l.hooks, h) }

func TestWorkerLifecycleShutdownCleansPartialOutput(t *testing.T) {
	h := newHarness(t, fakeModeHang)

	id := uuid.New()

	task, err := service.NewPackageTask(id, service.Input{ID: id}, &config.Config{PlayoutPath: h.playout})
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- h.manager.ExecuteTask(context.Background(), task) }()

	h.waitForStart()

	srv := asynq.NewServer(asynq.RedisClientOpt{Addr: "127.0.0.1:1"}, asynq.Config{Concurrency: 1})
	lc := &fakeLifecycle{}
	taskrunner.Run(lc, srv, h.manager)
	require.Len(t, lc.hooks, 1)

	require.NoError(t, lc.hooks[0].OnStop(context.Background()))

	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("packaging task did not stop through the worker shutdown hook")
	}

	assert.Empty(t, h.dirEntries(id), "worker shutdown must not leave partial output")
}
