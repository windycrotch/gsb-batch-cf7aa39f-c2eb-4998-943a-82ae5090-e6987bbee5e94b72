package cmd

import "testing"

// TestStoreLatestActiveAndOrdering covers the backing logic for ID-less
// cancel and reconnect listings without needing a websocket: the latest
// active job is chosen by creation sequence, not lexicographic id.
func TestStoreLatestActiveAndOrdering(t *testing.T) {
	s := newStore()
	// Insert ids whose lexicographic order disagrees with creation order:
	// job-9, job-10, job-11. A string comparison would pick job-9 as latest.
	for _, id := range []string{"job-9", "job-10", "job-11"} {
		seq := dSeq()
		if !s.put(&job{id: id, seq: seq, clientID: "c1", phase: phaseQueued}) {
			t.Fatalf("put %s failed", id)
		}
	}

	latest, ok := s.latestActive("c1")
	if !ok {
		t.Fatal("no active job found")
	}
	if latest.id != "job-11" {
		t.Fatalf("latest active = %s, want job-11", latest.id)
	}

	// Finish the newest; latest must then be job-10.
	if _, won := latest.finish(Status{ID: latest.id, State: stateComplete}); !won {
		t.Fatal("finish should win once")
	}
	latest, ok = s.latestActive("c1")
	if !ok || latest.id != "job-10" {
		t.Fatalf("after finishing newest, latest = %v, want job-10", latest)
	}

	// forClient is newest-first by sequence and excludes other clients.
	if !s.put(&job{id: "job-foreign", seq: dSeq(), clientID: "c2", phase: phaseQueued}) {
		t.Fatal("put foreign failed")
	}
	owned := s.forClient("c1")
	if len(owned) != 3 {
		t.Fatalf("want 3 owned jobs, got %d", len(owned))
	}
	wantOrder := []string{"job-11", "job-10", "job-9"}
	for i, want := range wantOrder {
		if owned[i].id != want {
			t.Fatalf("position %d = %s, want %s", i, owned[i].id, want)
		}
	}
}

// TestJobFinishOnce: only the first terminal state is recorded or returned as
// winning; later cancels cannot change it or emit a second terminal.
func TestJobFinishOnce(t *testing.T) {
	j := &job{id: "j", phase: phaseRunning}
	first, won := j.finish(Status{ID: "j", State: stateComplete, Percent: 100})
	if !won || first.State != stateComplete {
		t.Fatalf("first finish should win, got won=%v status=%+v", won, first)
	}
	second, won := j.finish(Status{ID: "j", State: stateCancelled, Cancelled: true})
	if won {
		t.Fatal("second finish must not win")
	}
	if second.State != stateComplete {
		t.Fatalf("stored terminal changed to %+v", second)
	}
	if !j.isTerminal() {
		t.Fatal("job should be terminal")
	}
}

// TestQueueRemoveAndBounds: a queued entry can be removed to free its slot,
// and a full queue rejects additions rather than growing past the cap.
func TestQueueRemoveAndBounds(t *testing.T) {
	q := newQueue(2)
	j1 := &job{id: "a"}
	j2 := &job{id: "b"}
	j3 := &job{id: "c"}
	if !q.tryAdd(j1) || !q.tryAdd(j2) {
		t.Fatal("first two adds should fit")
	}
	if q.tryAdd(j3) {
		t.Fatal("third add should be rejected while full")
	}
	if !q.remove("a") {
		t.Fatal("removal of a queued job should succeed")
	}
	if q.remove("a") {
		t.Fatal("removing the same job twice should fail")
	}
	if !q.tryAdd(j3) {
		t.Fatal("freed slot should accept a new job")
	}
	got, ok := q.pop()
	if !ok || got.id != "b" {
		t.Fatalf("pop = %v, want b", got)
	}
}

// dSeq hands out increasing sequences for the store test.
var seqCounter uint64

func dSeq() uint64 {
	seqCounter++
	return seqCounter
}
