package packaging

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
)

const registryPollInterval = 5 * time.Millisecond

// WaitPollInterval is the interval used by callers that poll shared state.
const WaitPollInterval = 10 * time.Millisecond

// Registry keeps track of packaging jobs running in the current process so
// that a deletion or a worker shutdown can cancel them immediately instead of
// waiting for the deletion tombstone to be observed by the lease heartbeat.
//
// The registry is process-local by design: it is an optimization on top of the
// shared State tombstone, which remains the source of truth across processes.
type Registry struct {
	mu     sync.Mutex
	active map[uuid.UUID]map[Token]context.CancelCauseFunc
}

// NewRegistry returns an empty Registry.
func NewRegistry() *Registry {
	return &Registry{
		active: make(map[uuid.UUID]map[Token]context.CancelCauseFunc),
	}
}

// Register tracks the cancel function of a running job.
func (r *Registry) Register(id uuid.UUID, token Token, cancel context.CancelCauseFunc) {
	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.active[id] == nil {
		r.active[id] = make(map[Token]context.CancelCauseFunc)
	}

	r.active[id][token] = cancel
}

// Unregister stops tracking a job. It must be called once the job has finished
// its cleanup, so that Wait can be used to know that the output directory is
// no longer being written.
func (r *Registry) Unregister(id uuid.UUID, token Token) {
	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	jobs, ok := r.active[id]
	if !ok {
		return
	}

	delete(jobs, token)

	if len(jobs) == 0 {
		delete(r.active, id)
	}
}

// Cancel asks every job of the given input running in this process to stop
// with the given cause.
func (r *Registry) Cancel(id uuid.UUID, cause error) {
	if r == nil {
		return
	}

	r.mu.Lock()
	cancels := make([]context.CancelCauseFunc, 0, len(r.active[id]))
	for _, cancel := range r.active[id] {
		cancels = append(cancels, cancel)
	}
	r.mu.Unlock()

	for _, cancel := range cancels {
		cancel(cause)
	}
}

// CancelAll asks every job running in this process to stop with the given
// cause.
func (r *Registry) CancelAll(cause error) {
	if r == nil {
		return
	}

	r.mu.Lock()
	cancels := make([]context.CancelCauseFunc, 0)
	for _, jobs := range r.active {
		for _, cancel := range jobs {
			cancels = append(cancels, cancel)
		}
	}
	r.mu.Unlock()

	for _, cancel := range cancels {
		cancel(cause)
	}
}

// Wait blocks until no job of the given input is tracked anymore, or until the
// context is done.
func (r *Registry) Wait(ctx context.Context, id uuid.UUID) error {
	if r == nil {
		return nil
	}

	ticker := time.NewTicker(registryPollInterval)
	defer ticker.Stop()

	for {
		r.mu.Lock()
		remaining := len(r.active[id])
		r.mu.Unlock()

		if remaining == 0 {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// WaitAll blocks until every tracked job has finished, or until the context is
// done.
func (r *Registry) WaitAll(ctx context.Context) error {
	if r == nil {
		return nil
	}

	ticker := time.NewTicker(registryPollInterval)
	defer ticker.Stop()

	for {
		r.mu.Lock()
		remaining := 0
		for _, jobs := range r.active {
			remaining += len(jobs)
		}
		r.mu.Unlock()

		if remaining == 0 {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
