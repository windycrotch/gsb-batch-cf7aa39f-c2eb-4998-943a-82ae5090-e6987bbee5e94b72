package subtitles

import (
	"context"
	"errors"
	"math/rand"
	"testing"

	"github.com/m314dev/subapi"
)

// matchingSpeech builds a Speech that accepts srtFile(starts...) (with cues
// taken from the same onset stream) and rejects unrelated timelines.
func matchingSpeech(t *testing.T) (*Speech, []float64) {
	t.Helper()
	rng := rand.New(rand.NewSource(11))
	var onsets []float64
	for x := 5.0; x < 3000; x += 2 + rng.Float64()*8 {
		onsets = append(onsets, x)
	}
	return &Speech{Onsets: onsets, Windows: [][2]float64{{0, 3000}}}, onsets
}

// cuesFrom builds cue starts from a subset of the onsets, the way a real
// subtitle captions most but not every spoken line.
func cuesFrom(onsets []float64) []float64 {
	var cues []float64
	for i, o := range onsets {
		if i%4 != 0 {
			cues = append(cues, o)
		}
	}
	return cues
}

// --- Cancellation -----------------------------------------------------------

// Once the context is cancelled, no further candidate download may start and
// the error must be the context's own, not ErrNoMatch.
func TestFetchCancelStopsDownloads(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	src := &fakeSource{name: "src"}
	src.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		// first candidate blocks until cancellation, like an HTTP request in
		// flight; the remaining ones must never be touched afterwards.
		return []subapi.Candidate{
			src.ctxCandidate("blocking"),
			src.okCandidate("never-1", "id1", srtFile(1, 2, 3)),
			src.okCandidate("never-2", "id2", srtFile(4, 5, 6)),
		}, nil
	}

	c := &Client{Sources: []subapi.Source{src}}
	cancel() // cancelled before Fetch even starts

	_, err := c.Fetch(ctx, subapi.Query{Lang: "en"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if errors.Is(err, ErrNoMatch) {
		t.Fatalf("cancellation was reported as ErrNoMatch: %v", err)
	}
	if src.fetchN != 0 {
		t.Fatalf("%d downloads started after cancellation, want 0", src.fetchN)
	}
}

// A download that was already running when the cancel happened, and still
// returns bytes, must not be accepted as a successful result.
func TestFetchCancelDiscardsLateDownload(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	data := srtFile(1, 2, 3)
	src := &fakeSource{name: "src"}
	src.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		return []subapi.Candidate{
			src.candidate("late", "id1", func(ctx context.Context) ([]byte, error) {
				cancel()         // cancel while the download is in flight...
				return data, nil // ...yet it completes successfully anyway
			}),
			src.okCandidate("never", "id2", data),
		}, nil
	}

	c := &Client{Sources: []subapi.Source{src}}
	_, err := c.Fetch(ctx, subapi.Query{Lang: "en"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if src.fetchN != 1 {
		t.Fatalf("fetched %d candidates, want exactly the one in flight (1)", src.fetchN)
	}
}

// Cancellation between sources: the next source's Find must not be called.
func TestFetchCancelBetweenSources(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	first := &fakeSource{name: "first"}
	first.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		cancel()
		return nil, nil // nothing here, so the loop would move to second...
	}
	second := &fakeSource{name: "second"}
	second.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		t.Error("second source was searched after cancellation")
		return nil, nil
	}

	c := &Client{Sources: []subapi.Source{first, second}}
	_, err := c.Fetch(ctx, subapi.Query{Lang: "en"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if len(second.findCalls) != 0 {
		t.Fatalf("second source Find called %d times after cancel", len(second.findCalls))
	}
}

// A Find that fails because the context ended is a cancellation, not a source
// failure folded into ErrNoMatch.
func TestFetchCancelInFind(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	src := &fakeSource{name: "src"}
	src.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		cancel()
		return nil, context.Canceled
	}
	c := &Client{Sources: []subapi.Source{src}}
	_, err := c.Fetch(ctx, subapi.Query{Lang: "en"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

// --- Per-source failure cap -------------------------------------------------

// A source whose candidate downloads keep failing has a bounded budget: once
// reached, its remaining candidates are skipped and the next source runs.
func TestSourceFailureCapSkipsToNextSource(t *testing.T) {
	boom := errors.New("boom")
	bad := &fakeSource{name: "bad"}
	bad.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		cands := []subapi.Candidate{
			bad.failingCandidate("b1", boom),
			bad.failingCandidate("b2", boom),
			bad.failingCandidate("b3", boom),
			bad.failingCandidate("b4", boom), // must not be downloaded
		}
		return cands, nil
	}
	good := &fakeSource{name: "good"}
	good.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		return []subapi.Candidate{good.okCandidate("g1", "gid", srtFile(1, 2, 3))}, nil
	}

	c := &Client{Sources: []subapi.Source{bad, good}, MaxSourceFailures: 3, MaxTriesPerSource: 10}
	res, err := c.Fetch(context.Background(), subapi.Query{Lang: "en"})
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if res.Source != "good" {
		t.Fatalf("got source %q, want good", res.Source)
	}
	if bad.fetchN != 3 {
		t.Fatalf("bad source got %d download attempts, want cap of 3", bad.fetchN)
	}
	if good.fetchN != 1 {
		t.Fatalf("good source was not tried")
	}
}

// The cap also bounds a source whose Find itself fails repeatedly across the
// fallback language passes, and the request ends in a recognisable ErrNoMatch
// rather than looping on the bad source forever.
func TestSourceFailureCapOnFindAcrossFallback(t *testing.T) {
	boom := errors.New("find boom")
	bad := &fakeSource{name: "bad"}
	bad.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		return nil, boom
	}
	good := &fakeSource{name: "good"}
	good.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		return nil, nil // healthy, simply has nothing
	}

	tr := &fakeTranslator{}
	c := &Client{
		Sources:           []subapi.Source{bad, good},
		MaxSourceFailures: 2,
		TranslateWith:     tr,
		FallbackLangs:     []string{"EN", "FR", "DE"},
	}
	_, err := c.Fetch(context.Background(), subapi.Query{Lang: "ar"})
	if !errors.Is(err, ErrNoMatch) {
		t.Fatalf("err = %v, want ErrNoMatch", err)
	}
	// One Find per language pass (ar, EN, FR, DE), but bad is skipped after 2.
	want := 2
	if len(bad.findCalls) != want {
		t.Fatalf("bad source Find called %d times, want %d: %v", len(bad.findCalls), want, bad.findCalls)
	}
	// good keeps being consulted on every pass.
	if len(good.findCalls) != 4 {
		t.Fatalf("good source Find calls = %d, want 4", len(good.findCalls))
	}
	if tr.callCount() != 0 {
		t.Fatalf("no translation should be paid for when nothing was verified")
	}
}

// A source that recovers gets its streak cleared, so one intermittent failure
// doesn't burn its whole budget.
func TestSourceFailureStreakResetsOnSuccess(t *testing.T) {
	boom := errors.New("boom")
	src := &fakeSource{name: "flaky"}
	calls := 0
	src.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		calls++
		if calls == 1 {
			return []subapi.Candidate{
				src.failingCandidate("f1", boom),
				src.failingCandidate("f2", boom),
			}, nil
		}
		return []subapi.Candidate{src.okCandidate("ok", "id", srtFile(1, 2, 3))}, nil
	}

	tr := &fakeTranslator{}
	c := &Client{
		Sources:           []subapi.Source{src},
		MaxSourceFailures: 3,
		TranslateWith:     tr,
		FallbackLangs:     []string{"EN"},
	}
	// First pass (ar): two failures, under the cap of 3. Second pass (EN)
	// succeeds; the earlier failures must not count against it. The
	// "translation" keeps the verified file's timings.
	tr.data = srtFile(1, 2, 3)
	res, err := c.Fetch(context.Background(), subapi.Query{Lang: "ar"})
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if res.Source != "flaky" {
		t.Fatalf("got source %q, want flaky", res.Source)
	}
}

// Audio-gate rejections don't count as source failures: a reachable source
// serving wrong-cut subtitles should be able to serve every candidate.
func TestAudioRejectionsDoNotConsumeFailureBudget(t *testing.T) {
	speech, onsets := matchingSpeech(t)
	good := srtFile(cuesFrom(onsets)...)
	junk := srtFile(900, 910, 920, 930, 940)

	src := &fakeSource{name: "src"}
	src.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		return []subapi.Candidate{
			src.okCandidate("wrong1", "w1", junk),
			src.okCandidate("wrong2", "w2", junk),
			src.okCandidate("wrong3", "w3", junk),
			src.okCandidate("right", "r1", good),
		}, nil
	}

	c := &Client{
		Sources:           []subapi.Source{src},
		Speech:            speech,
		MaxTriesPerSource: 10,
		MaxSourceFailures: 2, // would cut the run early if rejections counted
	}
	res, err := c.Fetch(context.Background(), subapi.Query{Lang: "en"})
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if res.Release != "right" {
		t.Fatalf("got %q, want right", res.Release)
	}
	if src.fetchN != 4 {
		t.Fatalf("downloaded %d of 4 candidates", src.fetchN)
	}
}

// --- Translation fallback ---------------------------------------------------

// The normal fallback: no subtitle in the asked language, one verifies in
// another language, it gets translated and the source language is preserved.
func TestTranslateFallbackSuccess(t *testing.T) {
	original := srtFile(1, 2, 3, 4)
	// A translation keeps the original's cue timings (text changes, times
	// don't), which is what sameTiming checks when there is no Speech.
	translated := srtFile(1, 2, 3, 4)
	tr := &fakeTranslator{data: translated}

	primary := &fakeSource{name: "p"}
	primary.findFor = func(q subapi.Query) ([]subapi.Candidate, error) {
		if q.Lang == "ar" {
			return nil, nil // nothing in the target language
		}
		return []subapi.Candidate{primary.okCandidate("en-sub", "nid-9", original)}, nil
	}

	c := &Client{
		Sources:       []subapi.Source{primary},
		TranslateWith: tr,
		FallbackLangs: []string{"EN"},
	}
	res, err := c.Fetch(context.Background(), subapi.Query{Lang: "ar"})
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if !res.Translated {
		t.Fatal("result not marked Translated")
	}
	if res.FromLang != "EN" {
		t.Fatalf("FromLang = %q, want EN", res.FromLang)
	}
	if res.Lang != "ar" {
		t.Fatalf("Lang = %q, want ar", res.Lang)
	}
	if string(res.Data) != string(translated) {
		t.Fatal("translated bytes were not returned")
	}
	if tr.callCount() != 1 {
		t.Fatalf("translator called %d times, want 1", tr.callCount())
	}
}

// If the context is cancelled after the alternative-language subtitle was
// verified but before translation, the paid call must not happen and the error
// must be a cancellation, not ErrNoMatch.
func TestTranslateFallbackCancelSkipsPaidCall(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	primary := &fakeSource{name: "p"}
	primary.findFor = func(q subapi.Query) ([]subapi.Candidate, error) {
		if q.Lang == "ar" {
			return nil, nil
		}
		return []subapi.Candidate{
			primary.candidate("en-sub", "nid-9", func(context.Context) ([]byte, error) {
				cancel() // verified, but the caller gave up before paying
				return srtFile(1, 2, 3), nil
			}),
		}, nil
	}
	tr := &fakeTranslator{}

	c := &Client{
		Sources:       []subapi.Source{primary},
		TranslateWith: tr,
		FallbackLangs: []string{"EN"},
	}
	_, err := c.Fetch(ctx, subapi.Query{Lang: "ar"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if errors.Is(err, ErrNoMatch) {
		t.Fatalf("cancellation hidden behind ErrNoMatch: %v", err)
	}
	if tr.callCount() != 0 {
		t.Fatalf("paid translation started %d times after cancellation", tr.callCount())
	}
}

// When nothing matches in any language and the context is alive, the result is
// still the recognisable ErrNoMatch (and no translation is paid for).
func TestTranslateFallbackNoMatchStaysNoMatch(t *testing.T) {
	empty := &fakeSource{name: "p"}
	empty.findFor = func(subapi.Query) ([]subapi.Candidate, error) { return nil, nil }
	tr := &fakeTranslator{}

	c := &Client{
		Sources:       []subapi.Source{empty},
		TranslateWith: tr,
		FallbackLangs: []string{"EN", "FR"},
	}
	_, err := c.Fetch(context.Background(), subapi.Query{Lang: "ar"})
	if !errors.Is(err, ErrNoMatch) {
		t.Fatalf("err = %v, want ErrNoMatch", err)
	}
	if tr.callCount() != 0 {
		t.Fatalf("translator called %d times, want 0", tr.callCount())
	}
}

// A verified alternative without an id can't be translated; the fallback keeps
// going and still reports ErrNoMatch instead of crashing.
func TestTranslateFallbackSkipsCandidatesWithoutID(t *testing.T) {
	src := &fakeSource{name: "p"}
	src.findFor = func(q subapi.Query) ([]subapi.Candidate, error) {
		if q.Lang == "ar" {
			return nil, nil
		}
		return []subapi.Candidate{src.okCandidate("no-id", "", srtFile(1, 2, 3))}, nil
	}
	tr := &fakeTranslator{}
	c := &Client{
		Sources:       []subapi.Source{src},
		TranslateWith: tr,
		FallbackLangs: []string{"EN"},
	}
	_, err := c.Fetch(context.Background(), subapi.Query{Lang: "ar"})
	if !errors.Is(err, ErrNoMatch) {
		t.Fatalf("err = %v, want ErrNoMatch", err)
	}
	if tr.callCount() != 0 {
		t.Fatalf("translator called without an id")
	}
}

// --- Normal paths ----------------------------------------------------------

// With no Speech verifier, the first downloadable candidate wins and carries
// its sync fields through untouched.
func TestNormalMatchWithoutSpeech(t *testing.T) {
	data := srtFile(1, 2, 3)
	src := &fakeSource{name: "src"}
	src.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		return []subapi.Candidate{
			src.failingCandidate("bad", errors.New("nope")),
			src.okCandidate("good", "id-1", data),
			src.okCandidate("never", "id-2", data),
		}, nil
	}
	c := &Client{Sources: []subapi.Source{src}, MaxSourceFailures: 2}
	res, err := c.Fetch(context.Background(), subapi.Query{Lang: "en"})
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if res.Release != "good" || res.ID != "id-1" || string(res.Data) != string(data) {
		t.Fatalf("unexpected result: %+v", res)
	}
	if src.fetchN != 2 {
		t.Fatalf("fetched %d, want 2", src.fetchN)
	}
}

// With Speech, a matching candidate comes back with the corrected bytes and
// sync information, and later candidates are not downloaded.
func TestNormalMatchWithSpeech(t *testing.T) {
	speech, onsets := matchingSpeech(t)
	good := srtFile(cuesFrom(onsets)...)

	src := &fakeSource{name: "src"}
	src.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		return []subapi.Candidate{
			src.okCandidate("right", "id-1", good),
			src.okCandidate("never", "id-2", good),
		}, nil
	}
	c := &Client{Sources: []subapi.Source{src}, Speech: speech}
	res, err := c.Fetch(context.Background(), subapi.Query{Lang: "en"})
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if res.Release != "right" {
		t.Fatalf("got %q, want right", res.Release)
	}
	if !res.Sync.Matched() {
		t.Fatalf("sync result not marked matched: %+v", res.Sync)
	}
	if src.fetchN != 1 {
		t.Fatalf("downloaded %d candidates, want 1", src.fetchN)
	}
}

// Every source empty is the ordinary no-match outcome.
func TestAllSourcesEmptyIsNoMatch(t *testing.T) {
	a := &fakeSource{name: "a"}
	a.findFor = func(subapi.Query) ([]subapi.Candidate, error) { return nil, nil }
	b := &fakeSource{name: "b"}
	b.findFor = func(subapi.Query) ([]subapi.Candidate, error) { return nil, nil }

	c := &Client{Sources: []subapi.Source{a, b}}
	_, err := c.Fetch(context.Background(), subapi.Query{Lang: "en"})
	if !errors.Is(err, ErrNoMatch) {
		t.Fatalf("err = %v, want ErrNoMatch", err)
	}
}
