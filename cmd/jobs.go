package cmd

import (
	"sort"
	"sync"
)

// jobPhase is where a job is in its lifecycle.
type jobPhase int

const (
	phaseQueued jobPhase = iota
	phaseProbing
	phaseRunning
	phaseDone
)

// job is one transcode and everything needed to address, observe and stop it.
// A job belongs to exactly one client for its whole life.
type job struct {
	id       string
	seq      uint64 // Monotonic creation order, independent of the caller's id.
	clientID string
	msg      Message

	mu     sync.Mutex
	phase  jobPhase
	cancel bool         // Cancel requested before a runner existed.
	runner encodeRunner // Set when the worker picks the job up.
	final  *Status      // Set once, on reaching a terminal state.
}

// requestCancel marks the job cancelled and stops anything running. It returns
// true when this call drove the job to its terminal state, false if it was
// already terminal or a queued removal handled elsewhere.
func (j *job) requestCancel() (terminal bool) {
	j.mu.Lock()
	if j.phase == phaseDone {
		j.mu.Unlock()
		return false
	}
	wasQueued := j.phase == phaseQueued
	j.cancel = true
	r := j.runner
	j.mu.Unlock()

	if r != nil {
		r.Cancel()
	}
	return wasQueued
}

// isTerminal reports whether a final status has been recorded.
func (j *job) isTerminal() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.phase == phaseDone
}

// cancelled reports whether cancellation was requested.
func (j *job) cancelled() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.cancel
}

// finish records the single terminal status. Exactly one caller wins: later
// calls (a cancel landing as ffmpeg exits, a duplicate cancel) get back false
// and change nothing, so a terminal state is emitted at most once.
func (j *job) finish(s Status) (Status, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.phase == phaseDone {
		return *j.final, false
	}
	j.phase = phaseDone
	j.final = &s
	return s, true
}

// snapshot is the status a reconnecting or querying client should see.
func (j *job) snapshot() Status {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.final != nil {
		return *j.final
	}
	switch j.phase {
	case phaseRunning:
		return Status{ID: j.id, State: stateRunning}
	case phaseProbing:
		return Status{ID: j.id, State: stateProbing}
	default:
		return Status{ID: j.id, State: stateQueued}
	}
}

// store holds every job, including finished ones, so a reconnecting client can
// still fetch results. Finished jobs are retained up to maxFinishedJobs,
// oldest first.
type store struct {
	mu       sync.Mutex
	jobs     map[string]*job
	finished []string // IDs of terminal jobs, oldest first.
}

const maxFinishedJobs = 2000

func newStore() *store {
	return &store{jobs: make(map[string]*job)}
}

// put registers a new job. An existing ID is left untouched.
func (s *store) put(j *job) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.jobs[j.id]; exists {
		return false
	}
	s.jobs[j.id] = j
	return true
}

func (s *store) get(id string) (*job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	return j, ok
}

// markFinished records that a job reached a terminal state and evicts the
// oldest retained terminal jobs past the cap.
func (s *store) markFinished(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.finished = append(s.finished, id)
	if excess := len(s.finished) - maxFinishedJobs; excess > 0 {
		for _, old := range s.finished[:excess] {
			delete(s.jobs, old)
		}
		s.finished = s.finished[excess:]
	}
}

// activeForClient returns the client's jobs that have not finished, in the
// order they were created. Used on disconnect: a dropped connection cancels
// only its own owner's work.
func (s *store) activeForClient(clientID string) []*job {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*job
	for _, j := range s.jobs {
		if j.clientID != clientID {
			continue
		}
		j.mu.Lock()
		active := j.phase != phaseDone
		j.mu.Unlock()
		if active {
			out = append(out, j)
		}
	}
	return out
}

// latestActive returns the client's most recently created non-terminal job.
// It backs legacy ID-less "cancel" messages.
func (s *store) latestActive(clientID string) (*job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var latest *job
	for _, j := range s.jobs {
		if j.clientID != clientID {
			continue
		}
		j.mu.Lock()
		active := j.phase != phaseDone
		j.mu.Unlock()
		if active && (latest == nil || j.seq > latest.seq) {
			latest = j
		}
	}
	return latest, latest != nil
}

// forClient returns every job a client owns, newest first.
func (s *store) forClient(clientID string) []*job {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*job
	for _, j := range s.jobs {
		if j.clientID == clientID {
			out = append(out, j)
		}
	}
	// Order by creation sequence, which is robust regardless of id strings.
	sort.Slice(out, func(i, k int) bool { return out[i].seq > out[k].seq })
	return out
}

// queue is the bounded work queue. Unlike a buffered channel, entries can be
// removed again, so a cancel or a disconnect while queued frees the slot
// immediately instead of waiting for the worker.
type queue struct {
	mu      sync.Mutex
	cond    sync.Cond
	items   []*job
	closed  bool
	maxSize int
}

func newQueue(maxSize int) *queue {
	q := &queue{maxSize: maxSize}
	q.cond.L = &q.mu
	return q
}

// tryAdd appends a job unless the queue is full.
func (q *queue) tryAdd(j *job) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed || len(q.items) >= q.maxSize {
		return false
	}
	q.items = append(q.items, j)
	q.cond.Signal()
	return true
}

// remove deletes a still-queued job, reporting whether it was present.
func (q *queue) remove(id string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, j := range q.items {
		if j.id == id {
			q.items = append(q.items[:i], q.items[i+1:]...)
			return true
		}
	}
	return false
}

// pop blocks until a job is available. A cancelled queued job is skipped here
// rather than started.
func (q *queue) pop() (*job, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.items) == 0 {
		if q.closed {
			return nil, false
		}
		q.cond.Wait()
	}
	j := q.items[0]
	q.items = q.items[1:]
	return j, true
}

func (q *queue) close() {
	q.mu.Lock()
	q.closed = true
	q.cond.Broadcast()
	q.mu.Unlock()
}

// size is used by tests and diagnostics.
func (q *queue) size() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}
