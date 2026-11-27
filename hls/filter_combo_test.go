package hls

import (
	"errors"
	"strings"
	"sync"
	"testing"

	manifestor "github.com/datvietvac-techhub/manifestor"
)

// comboPlaylist exercises the full pipeline in one input: an origin video
// variant, an origin audio track, an origin subtitle track, and an origin
// I-frame stream, all with relative URIs.
const comboPlaylist = `#EXTM3U
#EXT-X-VERSION:6
#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="a",NAME="Original",LANGUAGE="tg",DEFAULT=YES,AUTOSELECT=YES,URI="audio/tg.m3u8"
#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID="s",NAME="Vietnamese",LANGUAGE="vi",URI="subs/vi.m3u8"
#EXT-X-I-FRAME-STREAM-INF:BANDWIDTH=200000,RESOLUTION=640x360,URI="iframe/360p.m3u8"
#EXT-X-STREAM-INF:BANDWIDTH=1000000,RESOLUTION=640x360,AUDIO="a",SUBTITLES="s"
video/360p.m3u8
`

// comboOptions is the canonical "everything at once" option set. It filters,
// rewrites (absolute → CDN → token), injects every stream type, clears origin
// audio, and rewrites injected audio labels by language.
func comboOptions() []Option {
	return []Option{
		WithMaxBandwidth(5000000),
		WithAbsoluteURIs("https://origin.example.com/bucket/"),
		WithCDNBaseURL("https://cdn.example.com"),
		WithAuthToken("tok123"),
		WithClearAudioTracks(),
		WithInjectVariant(VariantParams{
			URI: "video/1080p.m3u8", Bandwidth: 8000000, Codecs: "avc1.640028",
			Width: 1920, Height: 1080, AudioGroupID: "a",
		}),
		WithInjectAudioTrack(AudioTrackParams{
			GroupID: "a", Name: "Injected Dub", Language: "en",
			URI: "audio/en.m3u8", Default: true, AutoSelect: true,
		}),
		WithInjectSubtitle(SubtitleTrackParams{
			GroupID: "s", Name: "Injected Subs", Language: "en", URI: "subs/en.m3u8",
		}),
		WithInjectIFrame(IFrameParams{
			URI: "iframe/1080p.m3u8", Bandwidth: 500000, Width: 1920, Height: 1080,
		}),
		WithAudioLabelByLanguage(map[string]string{"en": "Should Not Override"}),
	}
}

// assertAllURIsAbsoluteAndSigned fails if any of uris is relative or lacks the
// expected CDN host / token.
func assertAllURIsAbsoluteAndSigned(t *testing.T, uris []string, token string) {
	t.Helper()
	for _, u := range uris {
		if !strings.HasPrefix(u, "https://cdn.example.com/") {
			t.Errorf("URI %q not rewritten to CDN", u)
		}
		if !strings.Contains(u, "token="+token) {
			t.Errorf("URI %q missing auth token", u)
		}
	}
}

// TestFilterPlaylist_InjectedStreamsAndURIRewritesTogether verifies that
// injected audio, subtitle, and I-frame streams receive exactly the same
// absolute-URI resolution, CDN rewrite, and token append as surviving origin
// streams, all in a single pass.
func TestFilterPlaylist_InjectedStreamsAndURIRewritesTogether(t *testing.T) {
	out, err := Filter(comboPlaylist, comboOptions()...)
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	p, err := Parse(out)
	if err != nil {
		t.Fatalf("re-parse: %v", err)
	}

	// Origin variant survived the bandwidth filter and was rewritten.
	if len(p.Variants) != 2 {
		t.Fatalf("variants = %d, want 2 (1 origin + 1 injected)", len(p.Variants))
	}
	var variantURIs []string
	for _, v := range p.Variants {
		variantURIs = append(variantURIs, v.URI)
	}
	assertAllURIsAbsoluteAndSigned(t, variantURIs, "tok123")

	var audioURIs, subURIs, iframeURIs []string
	for _, a := range p.AudioTracks {
		audioURIs = append(audioURIs, a.URI)
	}
	for _, s := range p.Subtitles {
		subURIs = append(subURIs, s.URI)
	}
	for _, f := range p.IFrames {
		iframeURIs = append(iframeURIs, f.URI)
	}
	assertAllURIsAbsoluteAndSigned(t, audioURIs, "tok123")
	assertAllURIsAbsoluteAndSigned(t, subURIs, "tok123")
	assertAllURIsAbsoluteAndSigned(t, iframeURIs, "tok123")

	// Every injected stream must be present exactly once and carry the CDN URL.
	want := []string{
		"https://cdn.example.com/bucket/video/1080p.m3u8?token=tok123",
		"https://cdn.example.com/bucket/audio/en.m3u8?token=tok123",
		"https://cdn.example.com/bucket/subs/en.m3u8?token=tok123",
		"https://cdn.example.com/bucket/iframe/1080p.m3u8?token=tok123",
	}
	all := strings.Join(append(append(append(variantURIs, audioURIs...), subURIs...), iframeURIs...), "\n")
	for _, w := range want {
		if n := strings.Count(all, w); n != 1 {
			t.Errorf("injected URI %q appears %d times, want 1\noutput:\n%s", w, n, out)
		}
	}

	// Injected variant carries its display attributes intact.
	var injected *Variant
	for i := range p.Variants {
		if strings.Contains(p.Variants[i].URI, "1080p") {
			injected = &p.Variants[i]
		}
	}
	if injected == nil {
		t.Fatal("injected 1080p variant missing")
	}
	if injected.Bandwidth != 8000000 || injected.Width != 1920 || injected.Height != 1080 {
		t.Errorf("injected variant attributes lost: %+v", *injected)
	}
}

// TestFilterPlaylist_ClearAudioThenInjectPreservesInjectedName verifies that
// clearing origin audio leaves only injected audio, whose NAME is not rewritten
// by WithAudioLabelByLanguage even when its language matches.
func TestFilterPlaylist_ClearAudioThenInjectPreservesInjectedName(t *testing.T) {
	out, err := Filter(comboPlaylist,
		WithAbsoluteURIs("https://origin.example.com/bucket/"),
		WithCDNBaseURL("https://cdn.example.com"),
		WithAuthToken("tok123"),
		WithClearAudioTracks(),
		WithInjectAudioTrack(AudioTrackParams{
			GroupID: "a", Name: "Injected Dub", Language: "en",
			URI: "audio/en.m3u8", Default: true,
		}),
		WithAudioLabelByLanguage(map[string]string{"en": "Should Not Override"}),
	)
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	p, err := Parse(out)
	if err != nil {
		t.Fatalf("re-parse: %v", err)
	}
	if len(p.AudioTracks) != 1 {
		t.Fatalf("audio tracks = %d, want 1 (origin cleared, only injected)", len(p.AudioTracks))
	}
	got := p.AudioTracks[0]
	if got.Name != "Injected Dub" {
		t.Errorf("injected audio NAME = %q, want %q (must not be relabelled)", got.Name, "Injected Dub")
	}
	if got.URI != "https://cdn.example.com/bucket/audio/en.m3u8?token=tok123" {
		t.Errorf("injected audio URI = %q, not rewritten", got.URI)
	}
	// The cleared origin audio must not appear anywhere in the output.
	if strings.Contains(out, "audio/tg.m3u8") || strings.Contains(out, `NAME="Original"`) {
		t.Errorf("origin audio leaked into output:\n%s", out)
	}
}

// TestFilterPlaylist_ConcurrentCallsDoNotInterfere verifies that a single
// parsed MasterPlaylist can be shared across concurrent FilterPlaylist calls
// with different options, and that:
//   - the shared parse result is never mutated (no rewritten URIs, no injected
//     tracks leak into it), and
//   - every call produces exactly the same output as an isolated serial call.
func TestFilterPlaylist_ConcurrentCallsDoNotInterfere(t *testing.T) {
	shared, err := Parse(comboPlaylist)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}

	optsA := []Option{
		WithAbsoluteURIs("https://a.example.com/root/"),
		WithInjectAudioTrack(AudioTrackParams{GroupID: "a", Name: "A-dub", Language: "en", URI: "a/en.m3u8"}),
	}
	optsB := []Option{
		WithCDNBaseURL("https://b.example.com"),
		WithAbsoluteURIs("https://b.example.com/root/"),
		WithAuthToken("tokenB"),
		WithInjectSubtitle(SubtitleTrackParams{GroupID: "s", Name: "B-subs", Language: "en", URI: "b/en.m3u8"}),
	}

	// Reference outputs from isolated serial runs.
	wantA, err := FilterPlaylist(shared, optsA...)
	if err != nil {
		t.Fatalf("serial FilterPlaylist A: %v", err)
	}
	wantB, err := FilterPlaylist(shared, optsB...)
	if err != nil {
		t.Fatalf("serial FilterPlaylist B: %v", err)
	}
	gotA, _ := Serialize(wantA)
	gotB, _ := Serialize(wantB)

	const workers = 32
	var wg sync.WaitGroup
	errs := make(chan string, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			opts := optsA
			want := gotA
			if i%2 == 1 {
				opts, want = optsB, gotB
			}
			pl, err := FilterPlaylist(shared, opts...)
			if err != nil {
				errs <- "unexpected error: " + err.Error()
				return
			}
			got, err := Serialize(pl)
			if err != nil {
				errs <- "serialize error: " + err.Error()
				return
			}
			if got != want {
				errs <- "concurrent output diverged from serial output"
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}

	// The shared parse result must be untouched: relative URIs still relative,
	// and no injected tracks present.
	for _, v := range shared.Variants {
		if strings.Contains(v.URI, "://") {
			t.Errorf("shared variant URI mutated to absolute: %q", v.URI)
		}
	}
	for _, a := range shared.AudioTracks {
		if strings.Contains(a.Name, "A-dub") {
			t.Errorf("shared audio track polluted by injected track: %q", a.Name)
		}
		if strings.Contains(a.URI, "://") {
			t.Errorf("shared audio URI mutated: %q", a.URI)
		}
	}
	for _, s := range shared.Subtitles {
		if strings.Contains(s.Name, "B-subs") {
			t.Errorf("shared subtitle polluted by injected track: %q", s.Name)
		}
	}
}

// TestFilterPlaylist_DoesNotMutateInput verifies directly that FilterPlaylist
// leaves the caller's parsed playlist byte-for-byte unchanged.
func TestFilterPlaylist_DoesNotMutateInput(t *testing.T) {
	p, err := Parse(comboPlaylist)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	before, _ := Serialize(p)

	if _, err := FilterPlaylist(p, comboOptions()...); err != nil {
		t.Fatalf("FilterPlaylist: %v", err)
	}

	after, _ := Serialize(p)
	if before != after {
		t.Errorf("input playlist was mutated:\n--- before ---\n%s\n--- after ---\n%s", before, after)
	}
}

// TestFilter_NoVariantsRemain covers the error path both at the option level
// and through the string API: when no video variant survives, the result is a
// recognisable ErrNoVariantsRemain and no partial output.
func TestFilter_NoVariantsRemain(t *testing.T) {
	p, err := Parse(comboPlaylist)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	out, err := FilterPlaylist(p, WithCodec(manifestor.VP9))
	if !errors.Is(err, ErrNoVariantsRemain) {
		t.Fatalf("FilterPlaylist err = %v, want ErrNoVariantsRemain", err)
	}
	if out != nil {
		t.Errorf("FilterPlaylist returned non-nil playlist on error: %+v", out)
	}

	s, err := Filter(comboPlaylist, WithCodec(manifestor.VP9))
	if !errors.Is(err, ErrNoVariantsRemain) {
		t.Fatalf("Filter err = %v, want ErrNoVariantsRemain", err)
	}
	if s != "" {
		t.Errorf("Filter returned partial output on error: %q", s)
	}
}

// TestFilterPlaylist_InjectionWithoutSurvivingOriginStillValid documents that
// when origin variants are all filtered out but an injected variant is present,
// the output remains a valid playlist (the injected video counts as surviving).
func TestFilterPlaylist_InjectionWithoutSurvivingOriginStillValid(t *testing.T) {
	p, err := Parse(comboPlaylist)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	out, err := FilterPlaylist(p,
		WithCodec(manifestor.VP9), // removes every origin variant
		WithInjectVariant(VariantParams{URI: "video/vp9.m3u8", Bandwidth: 900000, Codecs: "vp09.00.10.08"}),
	)
	if err != nil {
		t.Fatalf("FilterPlaylist: %v", err)
	}
	if len(out.Variants) != 1 || out.Variants[0].URI != "video/vp9.m3u8" {
		t.Fatalf("variants = %+v, want only the injected variant", out.Variants)
	}
}

// TestFilter_Idempotent_SecondRunMatchesFirst verifies that running the same
// full option set twice (parse → filter → serialize, then re-running on the
// serialized output) produces identical output — no double tokens, no
// duplicated injected tracks.
func TestFilter_Idempotent_SecondRunMatchesFirst(t *testing.T) {
	opts := comboOptions()

	out1, err := Filter(comboPlaylist, opts...)
	if err != nil {
		t.Fatalf("first Filter: %v", err)
	}
	out2, err := Filter(out1, opts...)
	if err != nil {
		t.Fatalf("second Filter: %v", err)
	}
	if out1 != out2 {
		t.Fatalf("filter not idempotent\n--- first ---\n%s\n--- second ---\n%s", out1, out2)
	}

	// No URI may accumulate the token twice.
	if strings.Count(out2, "token=tok123") == 0 {
		t.Fatal("expected token to be present")
	}
	if strings.Contains(out2, "token=tok123&token=tok123") || strings.Contains(out2, "token=tok123%26") {
		t.Errorf("token appended twice:\n%s", out2)
	}
	// Each injected stream appears exactly once.
	for _, needle := range []string{"video/1080p.m3u8", "audio/en.m3u8", "subs/en.m3u8", "iframe/1080p.m3u8"} {
		if n := strings.Count(out2, needle); n != 1 {
			t.Errorf("%q appears %d times after second run, want 1\n%s", needle, n, out2)
		}
	}
}

// TestFilterPlaylist_Idempotent_SameParsedPlaylist verifies idempotency of
// FilterPlaylist applied twice to the same parsed input structure.
func TestFilterPlaylist_Idempotent_SameParsedPlaylist(t *testing.T) {
	p, err := Parse(comboPlaylist)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	opts := comboOptions()

	first, err := FilterPlaylist(p, opts...)
	if err != nil {
		t.Fatalf("first FilterPlaylist: %v", err)
	}
	second, err := FilterPlaylist(p, opts...)
	if err != nil {
		t.Fatalf("second FilterPlaylist: %v", err)
	}
	firstOut, _ := Serialize(first)
	secondOut, _ := Serialize(second)
	if firstOut != secondOut {
		t.Fatalf("FilterPlaylist not idempotent\n--- first ---\n%s\n--- second ---\n%s", firstOut, secondOut)
	}
}

// TestFilterPlaylist_NilPlaylistTreatedAsEmpty verifies the nil-safe clone path
// returns ErrNoVariantsRemain rather than panicking.
func TestFilterPlaylist_NilPlaylistTreatedAsEmpty(t *testing.T) {
	if _, err := FilterPlaylist(nil); !errors.Is(err, ErrNoVariantsRemain) {
		t.Fatalf("FilterPlaylist(nil) err = %v, want ErrNoVariantsRemain", err)
	}
	if cl := clonePlaylist(nil); cl == nil || len(cl.Variants) != 0 {
		t.Errorf("clonePlaylist(nil) = %+v, want non-nil empty playlist", cl)
	}
}
