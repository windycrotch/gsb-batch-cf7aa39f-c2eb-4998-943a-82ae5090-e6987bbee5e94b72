package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/packaging"
	"github.com/google/uuid"
	"github.com/hibiken/asynq"
)

const (
	TypeStreamPackage = "stream:package"

	defaultPlayoutPath = "/tmp"
	defaultLeaseTTL    = 30 * time.Second
	defaultHeartbeat   = 5 * time.Second
	// defaultJobTTL bounds how long an admitted job may stay queued (or wait
	// for a retry) without its input becoming admissible again.
	defaultJobTTL = 6 * time.Hour

	// packagingMaxRetry bounds how many times a failed packaging task is
	// retried before it is archived. Archived tasks keep the failure reason so
	// operators can inspect them.
	packagingMaxRetry = 3
	// packagingRetention keeps successful tasks visible for inspection.
	packagingRetention = 24 * time.Hour
)

var (
	// ErrPackagingInProgress means a packaging job for the same input is
	// already queued or running. The new request is merged into that job and no
	// new task is created.
	ErrPackagingInProgress = errors.New("packaging job already in progress")
	// ErrInputDeleted means the input does not exist (anymore), so no packaging
	// job may start for it.
	ErrInputDeleted = errors.New("input was deleted")
	// ErrPackagingInterrupted means the job was stopped by a worker shutdown and
	// should be retried later.
	ErrPackagingInterrupted = errors.New("packaging job interrupted")
	// ErrPackagingLeaseLost means the job lost ownership of the input, usually
	// because another worker took over after a timeout.
	ErrPackagingLeaseLost = errors.New("packaging job lost its lease")
)

// StreamPayload is the queue payload of a packaging task.
type StreamPayload struct {
	ID          uuid.UUID `json:"id"`
	Input       Input     `json:"input"`
	Address     string    `json:"address"`
	PlayoutPath string    `json:"playout_path"`
	// Reservation is the token under which the request was admitted. Retries of
	// the same task keep it, so they can re-acquire the input, while a task
	// created by a merged (rejected) request never has one.
	Reservation string `json:"reservation,omitempty"`
}

// DecodeStreamPayload decodes a packaging task payload.
func DecodeStreamPayload(payload []byte) (StreamPayload, error) {
	var p StreamPayload
	err := json.Unmarshal(payload, &p)

	return p, err
}

// NewPackageTask builds a packaging task without an admission reservation.
func NewPackageTask(id uuid.UUID, input Input, cfg *config.Config) (*asynq.Task, error) {
	return NewReservedPackageTask(id, input, cfg, Reservation{})
}

// NewReservedPackageTask builds a packaging task carrying an admission
// reservation created by Manager.Admit.
func NewReservedPackageTask(id uuid.UUID, input Input, cfg *config.Config, res Reservation) (*asynq.Task, error) {
	playoutPath := defaultPlayoutPath
	if cfg != nil && cfg.PlayoutPath != "" {
		playoutPath = cfg.PlayoutPath
	}

	payload, err := json.Marshal(StreamPayload{
		ID:          id,
		Input:       input,
		Address:     "rtmp://media-server:1935",
		PlayoutPath: playoutPath,
		Reservation: string(res.Token),
	})
	if err != nil {
		return nil, err
	}

	// Failed packaging attempts are retried a few times with backoff, and
	// archived (with the error attached) once exhausted, so operators can see
	// them instead of losing the task. Successful tasks are retained briefly so
	// a completed job is also observable.
	return asynq.NewTask(TypeStreamPackage, payload,
		asynq.MaxRetry(packagingMaxRetry),
		asynq.Retention(packagingRetention),
	), nil
}

// Reservation is an accepted packaging request. Its token identifies the
// reservation in the shared state.
type Reservation struct {
	Token packaging.Token
}

// Manager owns the packaging task lifecycle: admission (merge/reject
// duplicates), execution, cancellation and output directory cleanup.
//
// The same Manager is used by the notification API, the input deletion path and
// the worker handlers so that their view of the world is consistent. The shared
// packaging.State keeps that guarantee across processes.
type Manager struct {
	state    packaging.State
	registry *packaging.Registry

	playoutPath string
	gpacBinary  string
	leaseTTL    time.Duration
	heartbeat   time.Duration
	jobTTL      time.Duration
}

// NewManager creates a packaging manager.
func NewManager(playoutPath, gpacBinary string, state packaging.State, registry *packaging.Registry) *Manager {
	if playoutPath == "" {
		playoutPath = defaultPlayoutPath
	}

	if gpacBinary == "" {
		gpacBinary = DefaultGPACBinary
	}

	if state == nil {
		state = packaging.NewMemoryState()
	}

	if registry == nil {
		registry = packaging.NewRegistry()
	}

	return &Manager{
		state:       state,
		registry:    registry,
		playoutPath: playoutPath,
		gpacBinary:  gpacBinary,
		leaseTTL:    defaultLeaseTTL,
		heartbeat:   defaultHeartbeat,
		jobTTL:      defaultJobTTL,
	}
}

// NewMemoryManager creates a manager with in-process state. It is intended for
// tests and single-process deployments.
func NewMemoryManager(playoutPath, gpacBinary string) *Manager {
	return NewManager(playoutPath, gpacBinary, packaging.NewMemoryState(), packaging.NewRegistry())
}

// NewConfigManager creates a manager from configuration. The shared state and
// registry must be provided by the caller so that every component of a process
// uses the same backends.
func NewConfigManager(cfg *config.Config, state packaging.State, registry *packaging.Registry) *Manager {
	if cfg == nil {
		return NewMemoryManager("", "")
	}

	m := NewManager(cfg.PlayoutPath, cfg.GPACBinary, state, registry)

	if cfg.PackagingLeaseTTL > 0 {
		m.leaseTTL = cfg.PackagingLeaseTTL
	}

	if cfg.PackagingHeartbeat > 0 {
		m.heartbeat = cfg.PackagingHeartbeat
	}

	return m
}

var (
	defaultManagerMu sync.RWMutex
	defaultManager   *Manager
)

// UsePackagingManager installs the process-wide manager used by constructors
// that do not take one explicitly.
func UsePackagingManager(m *Manager) {
	defaultManagerMu.Lock()
	defer defaultManagerMu.Unlock()

	defaultManager = m
}

// DefaultManager returns the process-wide packaging manager, creating an
// in-memory one (configured from the environment) on first use.
func DefaultManager() *Manager {
	defaultManagerMu.RLock()
	m := defaultManager
	defaultManagerMu.RUnlock()

	if m != nil {
		return m
	}

	defaultManagerMu.Lock()
	defer defaultManagerMu.Unlock()

	if defaultManager == nil {
		playoutPath := defaultPlayoutPath
		if path := os.Getenv("PLAYOUT_PATH"); path != "" {
			playoutPath = path
		}

		defaultManager = NewMemoryManager(playoutPath, os.Getenv("GPAC_BINARY"))
	}

	return defaultManager
}

// Registry exposes the in-process job registry, used to stop jobs on deletion
// and shutdown.
func (m *Manager) Registry() *packaging.Registry {
	return m.registry
}

// SetTimings overrides the lease TTL and heartbeat interval. It is meant for
// tests and for wiring non-default configurations.
func (m *Manager) SetTimings(leaseTTL, heartbeat time.Duration) {
	if leaseTTL > 0 {
		m.leaseTTL = leaseTTL
	}

	if heartbeat > 0 {
		m.heartbeat = heartbeat
	}
}

// OutputDir returns the per-input output directory.
func (m *Manager) OutputDir(id uuid.UUID) string {
	return filepath.Join(m.playoutPath, id.String())
}

// RemoveOutput deletes the per-input output directory. It is safe to call when
// the directory does not exist.
func (m *Manager) RemoveOutput(id uuid.UUID) error {
	if err := os.RemoveAll(m.OutputDir(id)); err != nil {
		return fmt.Errorf("remove output directory: %w", err)
	}

	return nil
}

// Admit decides whether a packaging request may create a task.
//
// When accepted, the returned reservation must be released with CancelReservation
// if enqueueing fails. When the input is already queued or running,
// AdmissionQueued/AdmissionRunning is returned and no task must be created; when
// it was deleted, AdmissionDeleted is returned.
func (m *Manager) Admit(ctx context.Context, id uuid.UUID) (Reservation, packaging.Admission, error) {
	res := Reservation{Token: packaging.NewToken()}

	admission, err := m.state.Admit(ctx, id, res.Token, m.jobTTL)
	if err != nil {
		return Reservation{}, packaging.AdmissionAccepted, err
	}

	if admission == packaging.AdmissionAccepted {
		if err := m.state.SetStatus(ctx, id, packaging.StatusPending, ""); err != nil {
			_ = m.state.CancelAdmission(context.WithoutCancel(ctx), id, res.Token)

			return Reservation{}, packaging.AdmissionAccepted, err
		}
	}

	return res, admission, nil
}

// CancelReservation releases a reservation whose request will not produce a
// task, and records the failure so the interface does not report a job that
// does not exist as pending.
func (m *Manager) CancelReservation(ctx context.Context, id uuid.UUID, res Reservation) error {
	if err := m.state.CancelAdmission(ctx, id, res.Token); err != nil {
		return err
	}

	return m.state.SetStatus(ctx, id, packaging.StatusFailed, "packaging job could not be enqueued")
}

// Status reports the last known packaging status of an input.
func (m *Manager) Status(ctx context.Context, id uuid.UUID) (packaging.Status, string, error) {
	return m.state.Status(ctx, id)
}

// MarkDeleted records that the input was deleted so that queued tasks do not
// start the packager.
func (m *Manager) MarkDeleted(ctx context.Context, id uuid.UUID) error {
	return m.state.MarkDeleted(ctx, id)
}

// UnmarkDeleted rolls back MarkDeleted after a failed deletion.
func (m *Manager) UnmarkDeleted(ctx context.Context, id uuid.UUID) error {
	return m.state.UnmarkDeleted(ctx, id)
}

// CancelLocal stops jobs of the given input running in this process.
func (m *Manager) CancelLocal(id uuid.UUID) {
	m.registry.Cancel(id, ErrInputDeleted)
}

// WaitLocal waits until no job of the given input runs in this process, so that
// the output directory can be safely removed.
func (m *Manager) WaitLocal(ctx context.Context, id uuid.UUID) error {
	return m.registry.Wait(ctx, id)
}

// WaitIdle waits until no worker (in this process or another one) owns the
// execution lease of the input, or until the context is done.
func (m *Manager) WaitIdle(ctx context.Context, id uuid.UUID) error {
	ticker := time.NewTicker(packaging.WaitPollInterval)
	defer ticker.Stop()

	for {
		inUse, err := m.state.InUse(ctx, id)
		if err != nil {
			return err
		}

		if !inUse {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// InterruptAll stops every job running in this process (used on shutdown) and
// waits until their cleanup is done.
func (m *Manager) InterruptAll(ctx context.Context) error {
	m.registry.CancelAll(ErrPackagingInterrupted)

	return m.registry.WaitAll(ctx)
}

// ExecuteTask runs a packaging task. It is the asynq handler body.
func (m *Manager) ExecuteTask(ctx context.Context, t *asynq.Task) error {
	var p StreamPayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("failed to unmarshal json: %v: %w", err, asynq.SkipRetry)
	}

	log.Printf("Packaging stream %s", p.ID.String())

	lease, err := m.acquireExecution(ctx, p)
	if err != nil || lease == nil {
		return err
	}

	// keepJob controls whether the admitted job survives this attempt. It is
	// only kept when asynq will retry the task, so a retry still merges new
	// requests into the same job; once the job is over (success, deletion or
	// exhausted retries) the input becomes admissible again.
	var keepJob bool

	cleanupCtx := context.WithoutCancel(ctx)

	stopHeartbeat := func() {}
	defer func() {
		stopHeartbeat()
		m.endExecution(cleanupCtx, p, lease, keepJob)
	}()

	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	m.registry.Register(p.ID, lease.token, cancel)
	defer m.registry.Unregister(p.ID, lease.token)

	if err := m.state.SetStatus(ctx, p.ID, packaging.StatusRunning, ""); err != nil {
		return fmt.Errorf("set packaging status: %w", err)
	}

	stopHeartbeat = m.startHeartbeat(runCtx, p.ID, lease.token, cancel)

	runErr := m.runPackager(runCtx, p)
	cause := context.Cause(runCtx)

	switch {
	case errors.Is(cause, ErrInputDeleted):
		log.Printf("Packaging for input %s interrupted because the input was deleted", p.ID.String())

		return m.finishDeleted(cleanupCtx, p.ID, "input deleted during packaging")
	case errors.Is(cause, ErrPackagingInterrupted):
		log.Printf("Packaging for input %s interrupted by shutdown", p.ID.String())

		m.cleanPartial(p.ID)
		_ = m.state.SetStatus(cleanupCtx, p.ID, packaging.StatusFailed, "interrupted by shutdown")
		keepJob = willRetry(ctx)

		return fmt.Errorf("%w: input %s", ErrPackagingInterrupted, p.ID)
	case errors.Is(cause, ErrPackagingLeaseLost):
		log.Printf("Packaging for input %s lost its lease", p.ID.String())

		m.cleanPartial(p.ID)
		_ = m.state.SetStatus(cleanupCtx, p.ID, packaging.StatusFailed, "lease lost")
		keepJob = willRetry(ctx)

		return fmt.Errorf("%w: input %s", ErrPackagingLeaseLost, p.ID)
	case runErr != nil:
		log.Printf("Failed to execute packaging command for %s: %v", p.ID.String(), runErr)

		// Remove partial artifacts so a retry starts from a clean directory and
		// viewers never see a half-written playlist.
		m.cleanPartial(p.ID)
		_ = m.state.SetStatus(cleanupCtx, p.ID, packaging.StatusFailed, runErr.Error())
		keepJob = willRetry(ctx)

		return fmt.Errorf("failed to execute packaging command: %w", runErr)
	}

	log.Printf("Stream %s packaged successfully", p.ID.String())

	return m.state.SetStatus(cleanupCtx, p.ID, packaging.StatusSucceeded, "")
}

// executionLease is the lease acquired by a packaging task before it runs the
// packager.
type executionLease struct {
	token packaging.Token
}

// acquireExecution decides whether the task may run and takes its lease.
//
// It returns (nil, nil) when the task must be merged into another job instead
// of running.
func (m *Manager) acquireExecution(ctx context.Context, p StreamPayload) (*executionLease, error) {
	deleted, err := m.state.IsDeleted(ctx, p.ID)
	if err != nil {
		return nil, fmt.Errorf("check input state: %w", err)
	}

	if deleted {
		log.Printf("Input %s was deleted; skipping packaging", p.ID.String())

		return nil, m.finishDeleted(ctx, p.ID, "input deleted before packaging started")
	}

	// Reuse the admitted job token so a retry can take over its own job, while a
	// task created by a rejected (merged) request has none.
	token := packaging.Token(p.Reservation)
	if token == "" {
		token = packaging.NewToken()
	}

	result, err := m.state.BeginExecution(ctx, p.ID, token, m.leaseTTL, m.jobTTL)
	if err != nil {
		return nil, fmt.Errorf("acquire packaging lease: %w", err)
	}

	switch result {
	case packaging.LeaseBusy:
		// Another worker already packages this input; this task is merged into
		// the running job instead of writing to the same directory.
		log.Printf("Packaging for input %s already running; merging task", p.ID.String())

		return nil, nil
	case packaging.LeaseSuperseded:
		log.Printf("Packaging task for input %s was superseded by a newer request; merging", p.ID.String())

		return nil, nil
	case packaging.LeaseAcquired:
	}

	// Re-check after acquiring the lease: a deletion may have happened while
	// this task was waiting.
	if deleted, err = m.state.IsDeleted(ctx, p.ID); err != nil {
		_ = m.state.EndExecution(context.WithoutCancel(ctx), p.ID, token, false, m.jobTTL)

		return nil, fmt.Errorf("check input state: %w", err)
	} else if deleted {
		_ = m.state.EndExecution(context.WithoutCancel(ctx), p.ID, token, false, m.jobTTL)

		return nil, m.finishDeleted(ctx, p.ID, "input deleted before packaging started")
	}

	return &executionLease{token: token}, nil
}

// willRetry reports whether asynq will retry the current task, based on the
// retry counters asynq attaches to the handler context.
func willRetry(ctx context.Context) bool {
	retried, ok := asynq.GetRetryCount(ctx)
	if !ok {
		return false
	}

	maxRetry, ok := asynq.GetMaxRetry(ctx)
	if !ok {
		return false
	}

	return retried < maxRetry
}

func (m *Manager) endExecution(ctx context.Context, p StreamPayload, lease *executionLease, keepJob bool) {
	if err := m.state.EndExecution(ctx, p.ID, lease.token, keepJob, m.jobTTL); err != nil {
		log.Printf("Failed to release packaging lease for %s: %v", p.ID.String(), err)
	}
}

func (m *Manager) finishDeleted(ctx context.Context, id uuid.UUID, detail string) error {
	m.cleanPartial(id)

	return m.state.SetStatus(ctx, id, packaging.StatusDeleted, detail)
}

func (m *Manager) cleanPartial(id uuid.UUID) {
	if err := m.RemoveOutput(id); err != nil {
		log.Printf("Failed to clean output for input %s: %v", id.String(), err)
	}
}

func (m *Manager) runPackager(ctx context.Context, p StreamPayload) error {
	outputDir := m.OutputDir(p.ID)

	// Start from a clean directory so a crashed or interrupted previous run
	// cannot leave stale segments that would be served together with new ones.
	if err := os.RemoveAll(outputDir); err != nil {
		return fmt.Errorf("clean output directory: %w", err)
	}

	if err := os.MkdirAll(outputDir, 0o750); err != nil {
		return fmt.Errorf("create output directory: %w", err)
	}

	cfg := NewDefaultCommandConfig()
	builder := NewGPACCommandBuilder(cfg).WithBinary(m.gpacBinary)
	cmd := builder.Build(p.ID.String(), p.Address, m.playoutPath, p.Input)

	return cmd.ExecuteContext(ctx)
}

// startHeartbeat keeps the lease alive and stops the packager as soon as the
// input is deleted (possibly by another process) or the lease is lost.
func (m *Manager) startHeartbeat(ctx context.Context, id uuid.UUID, token packaging.Token, cancel context.CancelCauseFunc) func() {
	done := make(chan struct{})
	stopped := make(chan struct{})

	go func() {
		defer close(stopped)

		ticker := time.NewTicker(m.heartbeat)
		defer ticker.Stop()

		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
			}

			ok, err := m.state.Refresh(ctx, id, token, m.leaseTTL)
			if err != nil {
				log.Printf("Failed to refresh packaging lease for %s: %v", id.String(), err)

				continue
			}

			if !ok {
				cancel(ErrPackagingLeaseLost)

				return
			}

			deleted, err := m.state.IsDeleted(ctx, id)
			if err != nil {
				log.Printf("Failed to check deletion state for %s: %v", id.String(), err)

				continue
			}

			if deleted {
				cancel(ErrInputDeleted)

				return
			}
		}
	}()

	return func() {
		close(done)
		<-stopped
	}
}

// HandleStreamPackageTask runs a packaging task with the process-wide manager.
func HandleStreamPackageTask(ctx context.Context, t *asynq.Task) error {
	return DefaultManager().ExecuteTask(ctx, t)
}
