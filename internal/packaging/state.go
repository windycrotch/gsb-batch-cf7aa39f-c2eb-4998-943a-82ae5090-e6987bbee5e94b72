// Package packaging holds the shared state used to coordinate stream packaging
// jobs across the notification API, the workers and the input deletion path.
//
// A State implementation is responsible for:
//
//   - admission: at most one packaging job may be queued or running for a given
//     input, so two jobs never write the same HLS output directory at once;
//   - an execution lease: the worker that actually runs the packager owns the
//     input, which also protects against stale or duplicated queue entries;
//   - a deletion tombstone, so tasks that were already queued can notice that
//     their input is gone before starting (or while running) the packager;
//   - a coarse status, so packaging failures are observable instead of being
//     silently discarded.
//
// Two keys per input model this:
//
//   - the "job" key identifies the admitted packaging request. It exists while
//     a task is queued or waiting for a retry, and makes new requests merge
//     into it. It carries a TTL so a crash cannot block an input forever.
//   - the "lease" key identifies the worker currently running the packager. It
//     is refreshed by a heartbeat and expires if the worker dies.
package packaging

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Token identifies one admitted packaging request. Leases and reservations
// acquired with a token can only be refreshed or released by that same token,
// which prevents a late or duplicated task from stealing or dropping another
// job's keys.
type Token string

// NewToken returns a fresh, random token.
func NewToken() Token {
	return Token(uuid.NewString())
}

// Admission is the decision returned by State.Admit.
type Admission int

const (
	// AdmissionAccepted means the caller may enqueue a packaging task.
	AdmissionAccepted Admission = iota
	// AdmissionQueued means a task for the same input is already queued (or
	// waiting for a retry).
	AdmissionQueued
	// AdmissionRunning means a task for the same input is already running.
	AdmissionRunning
	// AdmissionDeleted means the input was deleted; no task may be created.
	AdmissionDeleted
)

// Status describes the last known state of a packaging job.
type Status string

const (
	// StatusPending means a packaging job was accepted but has not started.
	StatusPending Status = "pending"
	// StatusRunning means a worker is currently running the packager.
	StatusRunning Status = "running"
	// StatusSucceeded means the packager finished successfully.
	StatusSucceeded Status = "succeeded"
	// StatusFailed means the last execution attempt failed.
	StatusFailed Status = "failed"
	// StatusDeleted means the input was deleted and packaging was abandoned.
	StatusDeleted Status = "deleted"
)

// State is the shared coordination state for packaging jobs.
//
// Implementations must be safe for concurrent use. Multi-process deployments
// must use a State backend shared by the API, the workers and the deletion path
// (see RedisState).
type State interface {
	// Admit decides whether a packaging job may be accepted for the input. When
	// accepted, it records a job owned by the given token. The record expires
	// after jobTTL unless refreshed, so a crash cannot block the input forever.
	Admit(ctx context.Context, id uuid.UUID, token Token, jobTTL time.Duration) (Admission, error)
	// CancelAdmission drops a job record owned by the given token (used when the
	// caller failed to enqueue the task, or when a failed job will not retry).
	CancelAdmission(ctx context.Context, id uuid.UUID, token Token) error

	// BeginExecution takes the execution lease for the given token.
	//
	// It returns LeaseAcquired when the input is free (or already owned by the
	// token), LeaseBusy when another token is running, and LeaseSuperseded when
	// a newer job was admitted for the input.
	BeginExecution(ctx context.Context, id uuid.UUID, token Token, ttl, jobTTL time.Duration) (LeaseResult, error)
	// Refresh extends the execution lease TTL. It returns false when the lease
	// is not held by the given token anymore (for example because it expired).
	Refresh(ctx context.Context, id uuid.UUID, token Token, ttl time.Duration) (bool, error)
	// EndExecution releases the execution lease held by the given token. When
	// keepJob is true, the job record is refreshed instead of being dropped, so
	// a task waiting for an asynq retry still merges new requests.
	EndExecution(ctx context.Context, id uuid.UUID, token Token, keepJob bool, jobTTL time.Duration) error

	// InUse reports whether a worker currently owns the execution lease of the
	// input. The deletion path uses it to wait until the packager stopped
	// writing before removing the output directory.
	InUse(ctx context.Context, id uuid.UUID) (bool, error)

	// MarkDeleted records that the input was deleted and no new packaging job
	// may start for it. It also drops the job record so a queued task cannot
	// keep the input reserved after the deletion.
	MarkDeleted(ctx context.Context, id uuid.UUID) error
	// UnmarkDeleted removes the deletion tombstone (used when the deletion
	// itself failed and therefore should not take effect).
	UnmarkDeleted(ctx context.Context, id uuid.UUID) error
	// IsDeleted reports whether the input was deleted.
	IsDeleted(ctx context.Context, id uuid.UUID) (bool, error)

	// SetStatus records the status of the packaging job for observability.
	SetStatus(ctx context.Context, id uuid.UUID, status Status, detail string) error
	// Status returns the last recorded status and its detail. The empty Status
	// is returned when nothing was recorded yet.
	Status(ctx context.Context, id uuid.UUID) (Status, string, error)
}

// LeaseResult is the outcome of State.BeginExecution.
type LeaseResult int

const (
	// LeaseAcquired means the caller owns the input and may run the packager.
	LeaseAcquired LeaseResult = iota
	// LeaseBusy means another worker is running the packager for this input.
	LeaseBusy
	// LeaseSuperseded means a newer packaging job was admitted for this input,
	// so the current task is stale and must not run.
	LeaseSuperseded
)

type memoryJob struct {
	token   Token
	expires time.Time
}

type memoryLease struct {
	token   Token
	expires time.Time
}

type memoryStatus struct {
	status Status
	detail string
}

// MemoryState is an in-process State implementation. It is intended for tests
// and single-process deployments where the API and the workers share memory.
type MemoryState struct {
	mu      sync.Mutex
	jobs    map[uuid.UUID]memoryJob
	leases  map[uuid.UUID]memoryLease
	deleted map[uuid.UUID]bool
	status  map[uuid.UUID]memoryStatus
	now     func() time.Time
}

// NewMemoryState returns an empty in-memory State.
func NewMemoryState() *MemoryState {
	return &MemoryState{
		jobs:    make(map[uuid.UUID]memoryJob),
		leases:  make(map[uuid.UUID]memoryLease),
		deleted: make(map[uuid.UUID]bool),
		status:  make(map[uuid.UUID]memoryStatus),
		now:     time.Now,
	}
}

func (s *MemoryState) Admit(_ context.Context, id uuid.UUID, token Token, jobTTL time.Duration) (Admission, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.deleted[id] {
		return AdmissionDeleted, nil
	}

	now := s.now()

	if lease, ok := s.leases[id]; ok && now.Before(lease.expires) {
		return AdmissionRunning, nil
	}

	if job, ok := s.jobs[id]; ok && now.Before(job.expires) {
		// A queued (or retrying) job exists: refresh its TTL and merge.
		job.expires = now.Add(jobTTL)
		s.jobs[id] = job

		return AdmissionQueued, nil
	}

	s.jobs[id] = memoryJob{token: token, expires: now.Add(jobTTL)}

	return AdmissionAccepted, nil
}

func (s *MemoryState) CancelAdmission(_ context.Context, id uuid.UUID, token Token) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if job, ok := s.jobs[id]; ok && job.token == token {
		delete(s.jobs, id)
	}

	return nil
}

func (s *MemoryState) BeginExecution(_ context.Context, id uuid.UUID, token Token, ttl, jobTTL time.Duration) (LeaseResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// A deleted input can never be packaged, even by a task that still holds a
	// job record from before the deletion.
	if s.deleted[id] {
		delete(s.jobs, id)

		return LeaseSuperseded, nil
	}

	now := s.now()

	if job, ok := s.jobs[id]; ok && now.Before(job.expires) && job.token != token {
		return LeaseSuperseded, nil
	}

	if lease, ok := s.leases[id]; ok && now.Before(lease.expires) && lease.token != token {
		return LeaseBusy, nil
	}

	s.leases[id] = memoryLease{token: token, expires: now.Add(ttl)}
	s.jobs[id] = memoryJob{token: token, expires: now.Add(jobTTL)}

	return LeaseAcquired, nil
}

func (s *MemoryState) Refresh(_ context.Context, id uuid.UUID, token Token, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	lease, ok := s.leases[id]
	if !ok || lease.token != token || !s.now().Before(lease.expires) {
		return false, nil
	}

	lease.expires = s.now().Add(ttl)
	s.leases[id] = lease

	return true, nil
}

func (s *MemoryState) EndExecution(_ context.Context, id uuid.UUID, token Token, keepJob bool, jobTTL time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if lease, ok := s.leases[id]; ok && lease.token == token {
		delete(s.leases, id)
	}

	job, ok := s.jobs[id]
	if !ok || job.token != token {
		return nil
	}

	if keepJob && !s.deleted[id] {
		job.expires = s.now().Add(jobTTL)
		s.jobs[id] = job

		return nil
	}

	delete(s.jobs, id)

	return nil
}

func (s *MemoryState) InUse(_ context.Context, id uuid.UUID) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	lease, ok := s.leases[id]

	return ok && s.now().Before(lease.expires), nil
}

func (s *MemoryState) MarkDeleted(_ context.Context, id uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.deleted[id] = true
	delete(s.jobs, id)

	return nil
}

func (s *MemoryState) UnmarkDeleted(_ context.Context, id uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.deleted, id)

	return nil
}

func (s *MemoryState) IsDeleted(_ context.Context, id uuid.UUID) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.deleted[id], nil
}

func (s *MemoryState) SetStatus(_ context.Context, id uuid.UUID, status Status, detail string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.status[id] = memoryStatus{status: status, detail: detail}

	return nil
}

func (s *MemoryState) Status(_ context.Context, id uuid.UUID) (Status, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	st, ok := s.status[id]
	if !ok {
		return "", "", nil
	}

	return st.status, st.detail, nil
}
