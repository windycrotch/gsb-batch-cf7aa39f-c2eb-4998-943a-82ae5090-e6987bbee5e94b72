package subtitles

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/m314dev/subapi"
)

func post(t *testing.T, h http.Handler, body string, ctx context.Context) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "/subtitle", bytes.NewBufferString(body)).
		WithContext(ctx)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

// A cancelled request must answer 499, distinguishable from 404 (no match) and
// 502 (upstream failure).
func TestHandlerCancellationMapsTo499(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	src := &fakeSource{name: "src"}
	src.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		return []subapi.Candidate{src.ctxCandidate("blocking")}, nil
	}
	h := handlerWith([]subapi.Source{src}, nil, nil, nil)

	cancel()
	w := post(t, h, `{"lang":"en"}`, ctx)
	if w.Code != StatusClientClosedRequest {
		t.Fatalf("status = %d, want %d (body %s)", w.Code, StatusClientClosedRequest, w.Body.String())
	}
	if w.Code == http.StatusNotFound || w.Code == http.StatusBadGateway {
		t.Fatalf("cancellation collides with no-match/upstream status: %d", w.Code)
	}
}

// The ordinary no-match outcome stays 404.
func TestHandlerNoMatchMapsTo404(t *testing.T) {
	src := &fakeSource{name: "src"}
	src.findFor = func(subapi.Query) ([]subapi.Candidate, error) { return nil, nil }
	h := handlerWith([]subapi.Source{src}, nil, nil, nil)

	w := post(t, h, `{"lang":"en"}`, context.Background())
	if w.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 (body %s)", w.Code, w.Body.String())
	}
	if !bytes.Contains(w.Body.Bytes(), []byte(ErrNoMatch.Error())) {
		t.Fatalf("body should explain no match: %s", w.Body.String())
	}
}

// A source that errors still ends as ErrNoMatch once every source has been
// exhausted, so the API contract's 404 stands; the upstream errors are wrapped
// in the message.
func TestHandlerUpstreamFailureStillNoMatch404(t *testing.T) {
	src := &fakeSource{name: "src"}
	src.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		return nil, errors.New("upstream down")
	}
	h := handlerWith([]subapi.Source{src}, nil, nil, nil)

	w := post(t, h, `{"lang":"en"}`, context.Background())
	if w.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 (body %s)", w.Code, w.Body.String())
	}
	if !bytes.Contains(w.Body.Bytes(), []byte("upstream down")) {
		t.Fatalf("upstream error not carried in body: %s", w.Body.String())
	}
}

// Malformed JSON and missing lang remain plain 400s, unaffected by the new
// error mapping.
func TestHandlerBadRequest(t *testing.T) {
	h := handlerWith(nil, nil, nil, nil)
	if w := post(t, h, `{not json`, context.Background()); w.Code != http.StatusBadRequest {
		t.Fatalf("malformed json: status = %d, want 400", w.Code)
	}
	if w := post(t, h, `{}`, context.Background()); w.Code != http.StatusBadRequest {
		t.Fatalf("missing lang: status = %d, want 400", w.Code)
	}
}

// A successful match returns the corrected subtitle and sync fields.
func TestHandlerSuccess(t *testing.T) {
	data := srtFile(1, 2, 3)
	src := &fakeSource{name: "src"}
	src.findFor = func(subapi.Query) ([]subapi.Candidate, error) {
		return []subapi.Candidate{src.okCandidate("rel-1", "id-1", data)}, nil
	}
	h := handlerWith([]subapi.Source{src}, nil, nil, nil)

	w := post(t, h, `{"lang":"en"}`, context.Background())
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", w.Code, w.Body.String())
	}
	var got Response
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Source != "src" || got.Release != "rel-1" || got.Lang != "en" {
		t.Fatalf("unexpected response: %+v", got)
	}
	if got.SRT != string(data) {
		t.Fatalf("SRT not returned verbatim: %q", got.SRT)
	}
}

// translate:true with an injected fake translator exercises the fallback over
// HTTP and preserves the source language in the response.
func TestHandlerTranslateFallback(t *testing.T) {
	original := srtFile(1, 2, 3)
	translated := srtFile(1, 2, 3) // same timings, translated text
	tr := &fakeTranslator{data: translated}

	src := &fakeSource{name: "src"}
	src.findFor = func(q subapi.Query) ([]subapi.Candidate, error) {
		if q.Lang == "ar" {
			return nil, nil
		}
		return []subapi.Candidate{src.okCandidate("en-rel", "nid-1", original)}, nil
	}
	h := handlerWith([]subapi.Source{src}, tr, nil, nil)

	w := post(t, h, `{"lang":"ar","translate":true}`, context.Background())
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", w.Code, w.Body.String())
	}
	var got Response
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !got.Translated || got.FromLang != "EN" || got.Lang != "ar" {
		t.Fatalf("translation metadata wrong: %+v", got)
	}
	if got.SRT != string(translated) {
		t.Fatalf("translated SRT not returned: %q", got.SRT)
	}
}

// The public Handler still wires a real *subapi.SubDL as translator; with no
// pro source configured, translate:true simply doesn't enable the fallback.
func TestHandlerWithoutTranslatorIgnoresTranslateFlag(t *testing.T) {
	src := &fakeSource{name: "src"}
	src.findFor = func(subapi.Query) ([]subapi.Candidate, error) { return nil, nil }
	h := Handler([]subapi.Source{src}, nil)

	w := post(t, h, `{"lang":"en","translate":true}`, context.Background())
	if w.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", w.Code)
	}
}
