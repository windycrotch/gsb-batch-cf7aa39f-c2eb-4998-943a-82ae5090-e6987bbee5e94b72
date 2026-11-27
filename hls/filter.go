package hls

import (
	"net/url"
	"strconv"
	"strings"
)

// Filter parses content as an HLS Master Playlist, applies opts, and returns
// the filtered and transformed playlist serialized back to m3u8 format.
//
// Filters compose with AND logic: a variant must pass every active filter to
// survive. Transformers are applied after filtering, only to surviving variants.
//
// Filter is safe for concurrent use. Each call parses content independently, so
// concurrent or repeated calls never observe one another's URI rewrites or
// injected tracks.
func Filter(content string, opts ...Option) (string, error) {
	p, err := Parse(content)
	if err != nil {
		return "", err
	}
	out, err := FilterPlaylist(p, opts...)
	if err != nil {
		return "", err
	}
	return Serialize(out)
}

// FilterPlaylist applies opts to an already-parsed MasterPlaylist and returns a
// new MasterPlaylist holding the filtered, transformed, and injected result.
//
// The input p is never modified: FilterPlaylist works on a deep copy, so a
// single parsed playlist may be shared across concurrent calls without any call
// observing another's rewritten URIs or injected tracks. Applying the same opts
// twice to the same input produces the same output — URIs are not signed twice
// and injected streams are not duplicated.
//
// Injected audio, subtitle, and I-frame streams pass through the same
// absolute-URI resolution, CDN rewrite, token append, and signer transforms as
// surviving origin streams. If no video variant survives filtering,
// ErrNoVariantsRemain is returned.
func FilterPlaylist(p *MasterPlaylist, opts ...Option) (*MasterPlaylist, error) {
	cfg := &filterConfig{}
	for _, o := range opts {
		o(cfg)
	}

	// Work on a deep copy so the caller's parsed playlist is never mutated.
	src := clonePlaylist(p)

	// Identify streams that this option set injects. They are handled by the
	// upsert step below, not by the origin filter/transform pass — so re-running
	// the same filter treats its own previous injections as ours (replaced, not
	// filtered, relabelled, or duplicated).
	injectedVariantKeys := make(map[string]struct{}, len(cfg.injectVariants))
	for _, vp := range cfg.injectVariants {
		v := Variant(vp)
		v.URI = rewriteURI(v.URI, cfg)
		injectedVariantKeys[variantKey(v)] = struct{}{}
	}
	injectedIFrameKeys := make(map[string]struct{}, len(cfg.injectIFrames))
	for _, fp := range cfg.injectIFrames {
		f := IFrameStream(fp)
		f.URI = rewriteURI(f.URI, cfg)
		injectedIFrameKeys[iframeKey(f)] = struct{}{}
	}
	injectedAudioKeys := make(map[string]struct{}, len(cfg.injectAudioTracks))
	for _, ap := range cfg.injectAudioTracks {
		injectedAudioKeys[mediaTrackKey(MediaTrack{
			Type:     "AUDIO",
			GroupID:  ap.GroupID,
			Language: ap.Language,
			URI:      rewriteURI(ap.URI, cfg),
		})] = struct{}{}
	}

	// --- Filter and transform video variants (AND logic) ---
	variants := make([]Variant, 0, len(src.Variants))
	for _, v := range src.Variants {
		if _, injected := injectedVariantKeys[variantKey(v)]; injected {
			continue
		}
		if !variantPasses(&v, cfg) {
			continue
		}
		applyTransformers(&v, cfg)
		if cfg.subtitleGroupID != "" {
			v.SubtitleGroupID = cfg.subtitleGroupID
		}
		variants = append(variants, v)
	}

	// --- Filter I-frame streams (F-14) and rewrite their URIs ---
	iframes := make([]IFrameStream, 0, len(src.IFrames))
	for _, f := range src.IFrames {
		if _, injected := injectedIFrameKeys[iframeKey(f)]; injected {
			continue
		}
		if !iframePasses(&f, cfg) {
			continue
		}
		f.URI = rewriteURI(f.URI, cfg)
		iframes = append(iframes, f)
	}

	// --- Filter audio tracks by language (F-08, F-13), label, rewrite URIs ---
	audioTracks := filterAudioTracks(src.AudioTracks, cfg)
	for i := range audioTracks {
		audioTracks[i].URI = rewriteURI(audioTracks[i].URI, cfg)
	}
	// Apply language-keyed display names, skipping any track that this option
	// set injects (injected names are authoritative and never relabelled).
	if len(cfg.audioLabelByLang) > 0 {
		for i := range audioTracks {
			if _, injected := injectedAudioKeys[mediaTrackKey(audioTracks[i])]; injected {
				continue
			}
			if audioTracks[i].Language == "" {
				continue
			}
			if name, ok := cfg.audioLabelByLang[strings.ToLower(audioTracks[i].Language)]; ok {
				audioTracks[i].Name = name
			}
		}
	}

	// --- Copy subtitles and rewrite their URIs ---
	subtitles := make([]MediaTrack, 0, len(src.Subtitles))
	for _, t := range src.Subtitles {
		t.URI = rewriteURI(t.URI, cfg)
		subtitles = append(subtitles, t)
	}

	// --- Inject additional streams ---
	// Injected URIs flow through rewriteURI so absolute/CDN/token/signer apply
	// uniformly. Upserts keep the operation idempotent: re-running the same
	// filter drops the previously-injected stream instead of appending a copy.
	for _, vp := range cfg.injectVariants {
		v := Variant(vp)
		v.URI = rewriteURI(v.URI, cfg)
		variants = upsertVariant(variants, v)
	}
	for _, ap := range cfg.injectAudioTracks {
		audioTracks = upsertMediaTrack(audioTracks, MediaTrack{
			Type:       "AUDIO",
			GroupID:    ap.GroupID,
			Name:       ap.Name,
			Language:   ap.Language,
			URI:        rewriteURI(ap.URI, cfg),
			Default:    ap.Default,
			AutoSelect: ap.AutoSelect,
			Forced:     ap.Forced,
		})
	}
	for _, sp := range cfg.injectSubtitles {
		subtitles = upsertMediaTrack(subtitles, MediaTrack{
			Type:     "SUBTITLES",
			GroupID:  sp.GroupID,
			Name:     sp.Name,
			Language: sp.Language,
			URI:      rewriteURI(sp.URI, cfg),
			Default:  sp.Default,
			Forced:   sp.Forced,
		})
	}
	for _, fp := range cfg.injectIFrames {
		f := IFrameStream(fp)
		f.URI = rewriteURI(f.URI, cfg)
		iframes = upsertIFrame(iframes, f)
	}

	// A playlist with injected video variants but no surviving origin variant
	// still has playable video; only reject when the final variant list is empty.
	if len(variants) == 0 {
		return nil, ErrNoVariantsRemain
	}

	return &MasterPlaylist{
		Version:     src.Version,
		Variants:    variants,
		AudioTracks: audioTracks,
		Subtitles:   subtitles,
		IFrames:     iframes,
		Raw:         src.Raw,
	}, nil
}

// clonePlaylist returns a deep copy of p with all slice backing arrays freshly
// allocated so mutations to the copy cannot leak into the original.
func clonePlaylist(p *MasterPlaylist) *MasterPlaylist {
	if p == nil {
		return &MasterPlaylist{}
	}
	return &MasterPlaylist{
		Version:     p.Version,
		Variants:    append([]Variant(nil), p.Variants...),
		AudioTracks: append([]MediaTrack(nil), p.AudioTracks...),
		Subtitles:   append([]MediaTrack(nil), p.Subtitles...),
		IFrames:     append([]IFrameStream(nil), p.IFrames...),
		Raw:         append([]string(nil), p.Raw...),
	}
}

// upsertVariant replaces any existing variant with the same URI and bandwidth
// (removing it from its current position) and appends v at the end.
func upsertVariant(list []Variant, v Variant) []Variant {
	key := variantKey(v)
	out := make([]Variant, 0, len(list)+1)
	for _, x := range list {
		if variantKey(x) == key {
			continue
		}
		out = append(out, x)
	}
	return append(out, v)
}

// variantKey identifies a video variant by URI and bandwidth. Display
// attributes (codecs, resolution, audio group) are excluded so a re-parsed
// copy of the same injected variant is recognised rather than duplicated, and
// so a variant whose URI was signed in a previous pass still matches.
func variantKey(v Variant) string {
	return v.URI + "\x00" + strconv.Itoa(v.Bandwidth)
}

// mediaTrackKey identifies a media rendition by its stable attributes. NAME is
// deliberately excluded: it is display metadata that WithAudioLabelByLanguage
// may rewrite, so keying on it would let a re-filtered injected track slip past
// the upsert and be appended twice. Type is included so an AUDIO and a
// SUBTITLES entry with the same group/URI are not conflated.
func mediaTrackKey(t MediaTrack) string {
	return t.Type + "\x00" + t.GroupID + "\x00" + t.Language + "\x00" + t.URI
}

// upsertMediaTrack replaces any existing track with the same key and appends t.
func upsertMediaTrack(list []MediaTrack, t MediaTrack) []MediaTrack {
	key := mediaTrackKey(t)
	out := make([]MediaTrack, 0, len(list)+1)
	for _, x := range list {
		if mediaTrackKey(x) == key {
			continue
		}
		out = append(out, x)
	}
	return append(out, t)
}

// upsertIFrame replaces any existing I-frame stream with the same URI and
// bandwidth and appends f.
func upsertIFrame(list []IFrameStream, f IFrameStream) []IFrameStream {
	key := iframeKey(f)
	out := make([]IFrameStream, 0, len(list)+1)
	for _, x := range list {
		if iframeKey(x) == key {
			continue
		}
		out = append(out, x)
	}
	return append(out, f)
}

// iframeKey identifies an I-frame stream by URI and bandwidth.
func iframeKey(f IFrameStream) string {
	return f.URI + "\x00" + strconv.Itoa(f.Bandwidth)
}

// variantPasses reports whether v satisfies all active filters in cfg.
func variantPasses(v *Variant, cfg *filterConfig) bool {
	if cfg.codec != "" && !cfg.codec.MatchesCodec(v.Codecs) {
		return false
	}
	if cfg.maxWidth > 0 && v.Width > cfg.maxWidth {
		return false
	}
	if cfg.maxHeight > 0 && v.Height > cfg.maxHeight {
		return false
	}
	if cfg.minWidth > 0 && v.Width < cfg.minWidth {
		return false
	}
	if cfg.minHeight > 0 && v.Height < cfg.minHeight {
		return false
	}
	if cfg.exactWidth > 0 && v.Width != cfg.exactWidth {
		return false
	}
	if cfg.exactHeight > 0 && v.Height != cfg.exactHeight {
		return false
	}
	if cfg.maxBandwidth > 0 && v.Bandwidth > cfg.maxBandwidth {
		return false
	}
	if cfg.minBandwidth > 0 && v.Bandwidth < cfg.minBandwidth {
		return false
	}
	if cfg.maxFrameRate > 0 && v.FrameRate > cfg.maxFrameRate {
		return false
	}
	if cfg.customFilter != nil && !cfg.customFilter(v) {
		return false
	}
	return true
}

// iframePasses applies codec, resolution, and bandwidth filters to an I-frame stream (F-14).
func iframePasses(f *IFrameStream, cfg *filterConfig) bool {
	if cfg.codec != "" && !cfg.codec.MatchesCodec(f.Codecs) {
		return false
	}
	if cfg.maxWidth > 0 && f.Width > cfg.maxWidth {
		return false
	}
	if cfg.maxHeight > 0 && f.Height > cfg.maxHeight {
		return false
	}
	if cfg.minWidth > 0 && f.Width < cfg.minWidth {
		return false
	}
	if cfg.minHeight > 0 && f.Height < cfg.minHeight {
		return false
	}
	if cfg.exactWidth > 0 && f.Width != cfg.exactWidth {
		return false
	}
	if cfg.exactHeight > 0 && f.Height != cfg.exactHeight {
		return false
	}
	if cfg.maxBandwidth > 0 && f.Bandwidth > cfg.maxBandwidth {
		return false
	}
	if cfg.minBandwidth > 0 && f.Bandwidth < cfg.minBandwidth {
		return false
	}
	return true
}

// filterAudioTracks returns the audio tracks that pass the language filter.
// If no language filter is set, all tracks are preserved (F-13). If clearAudio
// is set, every origin track is dropped. Language-keyed display-name rewriting
// is applied separately by FilterPlaylist so it can skip injected tracks.
func filterAudioTracks(tracks []MediaTrack, cfg *filterConfig) []MediaTrack {
	if cfg.clearAudio {
		return nil
	}
	if cfg.audioLanguage == "" {
		return append([]MediaTrack(nil), tracks...)
	}
	out := make([]MediaTrack, 0, len(tracks))
	for _, t := range tracks {
		if strings.EqualFold(t.Language, cfg.audioLanguage) {
			out = append(out, t)
		}
	}
	return out
}

// applyTransformers rewrites the URI of a surviving variant according to cfg.
// Order: absolute URIs → CDN rewrite → auth token (T-01 → T-02 → T-03).
// Custom transformer runs last (T-04, T-06).
func applyTransformers(v *Variant, cfg *filterConfig) {
	v.URI = rewriteURI(v.URI, cfg)
	if cfg.customTransform != nil {
		cfg.customTransform(v)
	}
}

// rewriteURI applies the active URI transformers to a single URI string.
// It parses the URI only once for efficiency.
func rewriteURI(uri string, cfg *filterConfig) string {
	if cfg.absoluteOrigin == "" && cfg.cdnBaseURL == "" && cfg.authToken == "" && cfg.uriSigner == nil {
		return uri
	}
	u, err := url.Parse(uri)
	if err != nil {
		return uri
	}
	if cfg.absoluteOrigin != "" && !u.IsAbs() {
		origin := cfg.absoluteOrigin
		if !strings.HasSuffix(origin, "/") {
			origin += "/"
		}
		base, err := url.Parse(origin)
		if err == nil {
			u = base.ResolveReference(u)
		}
	}
	if cfg.cdnBaseURL != "" && u.IsAbs() {
		c, err := url.Parse(cfg.cdnBaseURL)
		if err == nil {
			u.Scheme = c.Scheme
			u.Host = c.Host
		}
	}
	if cfg.authToken != "" {
		q := u.Query()
		q.Set("token", cfg.authToken)
		u.RawQuery = q.Encode()
	}
	result := u.String()
	if cfg.uriSigner != nil && u.IsAbs() {
		result = cfg.uriSigner(result)
	}
	return result
}
