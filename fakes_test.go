package subtitles

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/m314dev/subapi"
)

// fakeSource is a test Source. Find and each candidate Fetch are closures over
// its counters, so a test can watch exactly how often the metered half ran and
// can model sources that ignore (or notice) context cancellation.
type fakeSource struct {
	name      string
	findCalls []string // languages each Find was asked for, in order
	fetchN    int      // number of candidate Fetch calls that started

	// findFor builds the candidates for one Find call. Returning an error
	// models a failing source.
	findFor func(q subapi.Query) ([]subapi.Candidate, error)
}

func (s *fakeSource) Name() string { return s.name }

func (s *fakeSource) Find(_ context.Context, q subapi.Query) ([]subapi.Candidate, error) {
	s.findCalls = append(s.findCalls, q.Lang)
	return s.findFor(q)
}

// candidate returns a Candidate whose Fetch reports through the source's
// counters. fetch may inspect the ctx to behave like a well-behaved client.
func (s *fakeSource) candidate(release, id string, fetch func(ctx context.Context) ([]byte, error)) subapi.Candidate {
	return subapi.Candidate{
		Source: s.name, Release: release, ID: id,
		Fetch: func(ctx context.Context) ([]byte, error) {
			s.fetchN++
			return fetch(ctx)
		},
	}
}

// okCandidate downloads data, succeeding even on a cancelled ctx so tests can
// prove the Client discards a download that finishes after cancellation.
func (s *fakeSource) okCandidate(release, id string, data []byte) subapi.Candidate {
	return s.candidate(release, id, func(context.Context) ([]byte, error) {
		return data, nil
	})
}

func (s *fakeSource) failingCandidate(release string, err error) subapi.Candidate {
	return s.candidate(release, "", func(context.Context) ([]byte, error) {
		return nil, err
	})
}

// ctxCandidate blocks until the ctx is done, then returns its error, like an
// HTTP client that honours cancellation.
func (s *fakeSource) ctxCandidate(release string) subapi.Candidate {
	return s.candidate(release, "", func(ctx context.Context) ([]byte, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
}

// fakeTranslator stands in for *subapi.SubDL so the paid fallback can be
// tested without a key.
type fakeTranslator struct {
	calls      int
	cancelled  bool
	data       []byte
	err        error
	blockUntil context.Context // if set, TranslateEp waits on it first
	mu         sync.Mutex
}

func (f *fakeTranslator) TranslateEp(ctx context.Context, nID, targetLang, tone string, season, episode int) (subapi.Job, error) {
	if f.blockUntil != nil {
		select {
		case <-f.blockUntil.Done():
		case <-ctx.Done():
		}
	}
	if err := ctx.Err(); err != nil {
		f.mu.Lock()
		f.cancelled = true
		f.mu.Unlock()
		return subapi.Job{}, err
	}
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	if f.err != nil {
		return subapi.Job{}, f.err
	}
	return subapi.Job{ID: "job-" + nID, RequestID: "req-" + nID}, nil
}

func (f *fakeTranslator) WaitTranslation(ctx context.Context, id string, _ time.Duration) (subapi.Job, error) {
	if err := ctx.Err(); err != nil {
		return subapi.Job{}, err
	}
	return subapi.Job{ID: id, DownloadReady: true, DownloadURL: "https://example.test/" + id}, nil
}

func (f *fakeTranslator) DownloadTranslation(ctx context.Context, job subapi.Job) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return f.data, nil
}

func (f *fakeTranslator) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// srtFile builds a minimal valid SRT whose cues start at the given times.
func srtFile(starts ...float64) []byte {
	var b []byte
	for i, s := range starts {
		ms := int(s*1000 + 0.5)
		ts := func(t int) string {
			return fmt.Sprintf("%02d:%02d:%02d,%03d", t/3600000, t/60000%60, t/1000%60, t%1000)
		}
		b = fmt.Appendf(b, "%d\n%s --> %s\nline %d\n\n", i+1, ts(ms), ts(ms+1500), i+1)
	}
	return b
}
