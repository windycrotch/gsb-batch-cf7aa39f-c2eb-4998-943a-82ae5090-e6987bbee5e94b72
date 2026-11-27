// Copyright 2026 The gogpu Authors
// SPDX-License-Identifier: MIT

package gpucontext

import (
	"sync"
	"unicode/utf8"
)

// IMESession coordinates one Input Method Editor composition between a UI
// framework and the host's IMEController/IMEEventSource (ADR-045). It owns the
// composition lifecycle — begin, update, commit, cancel, platform disable and
// delete-surrounding — so that every consumer applies the same rules instead
// of reimplementing them.
//
// Invariants enforced by the session:
//
//   - A composition only exists between BeginComposition and CommitComposition
//     or CancelComposition. After a cancel or a platform disable, a late
//     composition update cannot re-enter the composing state, and the stale
//     preedit is never treated as committed text.
//   - CommitComposition only takes effect while a composition is active. A
//     duplicate commit and a commit without a preceding begin are rejected and
//     leave the previously committed text untouched.
//   - IMEDeleteSurroundingEvent lengths are UTF-8 byte counts (see IMETextRange).
//     A request that runs past the stored surrounding text or lands inside a
//     multi-byte rune is dropped whole; a valid request is applied atomically
//     and the updated surrounding text is republished to the controller.
//   - Optional controller operations (IMECapabilities) that the platform does
//     not support degrade to no-ops; they never return an error or block.
//
// Threading: every method is safe to call from any goroutine. All state
// transitions happen under one mutex, so a CancelComposition racing an
// UpdateComposition has a deterministic winner with no data race. Calls into
// the controller and the commit handler are made without holding the mutex:
// platform IME APIs marshal onto a single thread (see IMEController), so a
// re-entrant session call from a platform callback must not self-deadlock.
type IMESession struct {
	mu sync.Mutex

	// controller drives the platform IME. It is never nil for a session
	// returned by NewIMESession.
	controller IMEController

	// capabilities is cached once: IMECapabilities is a static description of
	// the platform, so reading it on every call would only add goroutine
	// traffic into the host.
	capabilities IMECapabilities

	// onCommit, when set, receives every accepted commit string. It runs
	// outside the session mutex.
	onCommit func(string)

	// composing reports whether a composition is currently active.
	composing bool

	// disabled reports whether platform input has been disabled, by either
	// DisableInput or an OnIMEDisabled platform callback. While disabled the
	// session refuses to begin a composition.
	disabled bool

	// preedit is the latest IMEState.CompositionText of the active
	// composition. It is cleared on commit, cancel and disable.
	preedit string

	// committed is the last successfully committed string. Rejected commits
	// never overwrite it.
	committed string

	// surrounding is the latest surrounding text published to the platform.
	// It is only maintained when IMECapabilitySurroundingText is supported.
	surrounding IMESurroundingText
}

// IMESessionOption configures an IMESession at construction.
type IMESessionOption func(*IMESession)

// WithCommitHandler registers a function invoked with every accepted commit
// string, including commits delivered through the EventSource composition-end
// callback. Rejected commits (duplicate or without an active composition) are
// never delivered. The handler must be non-blocking and safe to call from the
// goroutine that runs CommitComposition or the platform event loop.
func WithCommitHandler(handler func(committed string)) IMESessionOption {
	return func(s *IMESession) {
		s.onCommit = handler
	}
}

// NewIMESession creates a coordinator over controller and wires itself to the
// IME lifecycle delivered by source. source may be nil or omit IMEEventSource,
// in which case the session still works through its explicit methods but does
// not receive platform cancel, disable or delete-surrounding callbacks.
//
// The composition callbacks of source (OnIMECompositionStart,
// OnIMECompositionUpdate, OnIMECompositionEnd) are wired as well, so a host
// that drives composition through its EventSource needs no extra glue.
// NewIMESession panics when controller is nil: a session without a controller
// cannot enable, disable or cancel the platform IME, and constructing one is
// a programmer error rather than a runtime condition.
func NewIMESession(controller IMEController, source EventSource, opts ...IMESessionOption) *IMESession {
	if controller == nil {
		panic("gpucontext: NewIMESession requires a non-nil IMEController")
	}

	session := &IMESession{
		controller:   controller,
		capabilities: controller.IMECapabilities(),
	}
	for _, opt := range opts {
		opt(session)
	}

	if source != nil {
		source.OnIMECompositionStart(session.handleCompositionStart)
		source.OnIMECompositionUpdate(session.handleCompositionUpdate)
		source.OnIMECompositionEnd(session.handleCompositionEnd)
		if events, ok := source.(IMEEventSource); ok {
			events.OnIMECanceled(session.handlePlatformCanceled)
			events.OnIMEDisabled(session.handlePlatformDisabled)
			events.OnIMEDeleteSurrounding(func(event IMEDeleteSurroundingEvent) {
				session.HandleDeleteSurrounding(event)
			})
		}
	}

	return session
}

// BeginComposition marks the start of a platform composition. It is a no-op
// returning false when input is disabled or a composition is already active;
// otherwise it returns true.
func (s *IMESession) BeginComposition() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.disabled || s.composing {
		return false
	}
	s.composing = true
	s.preedit = ""
	return true
}

// UpdateComposition records a composition update carrying the current IMEState.
// It returns false without changing any state when no composition is active
// (including a late update arriving after a cancel or a platform disable), when
// input is disabled, or when state fails IMEState.IsValid. An invalid update is
// dropped rather than partially applied.
func (s *IMESession) UpdateComposition(state IMEState) bool {
	if !state.IsValid() {
		return false
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.disabled || !s.composing {
		return false
	}
	s.preedit = state.CompositionText
	return true
}

// CommitComposition ends the active composition and stores text as the
// committed string, also delivering it to the WithCommitHandler. It returns
// false and leaves the previously committed text untouched when no composition
// is active — which covers a commit without BeginComposition and every
// duplicate commit — or when input is disabled. Cancellation and disable never
// reach this path, so preedit text can never be committed by them.
func (s *IMESession) CommitComposition(text string) bool {
	s.mu.Lock()
	if s.disabled || !s.composing {
		s.mu.Unlock()
		return false
	}
	s.composing = false
	s.preedit = ""
	s.committed = text
	handler := s.onCommit
	s.mu.Unlock()

	if handler != nil {
		handler(text)
	}
	return true
}

// CancelComposition abandons the active composition without committing its
// preedit and asks the platform to cancel its IME. It returns true when a
// composition was active and false otherwise. The committed string is never
// modified. A subsequent UpdateComposition is rejected until the next
// BeginComposition.
func (s *IMESession) CancelComposition() bool {
	s.mu.Lock()
	active := s.composing
	s.composing = false
	s.preedit = ""
	s.mu.Unlock()

	if active {
		// Cancel is baseline functionality on every IMEController; it has no
		// capability bit and needs no gating.
		s.controller.CancelIME()
	}
	return active
}

// DisableInput turns off platform text input, for example when the focused
// widget loses focus or is not a text field. Any in-flight composition is
// abandoned without committing, and later composition updates are rejected
// until EnableInput. The controller call is unconditional: enable/disable is
// baseline IMEController functionality.
func (s *IMESession) DisableInput() {
	s.mu.Lock()
	s.disabled = true
	s.composing = false
	s.preedit = ""
	s.mu.Unlock()

	s.controller.SetIMEEnabled(false)
}

// EnableInput re-enables platform text input after a prior DisableInput. It
// does not start a composition; the platform begins one through
// BeginComposition or the EventSource start callback.
func (s *IMESession) EnableInput() {
	s.mu.Lock()
	s.disabled = false
	s.mu.Unlock()

	s.controller.SetIMEEnabled(true)
}

// SetCursorArea forwards the caret rectangle used to position the candidate
// window. It is a no-op when the platform lacks IMECapabilityCursorArea.
func (s *IMESession) SetCursorArea(area IMECursorArea) {
	if !s.capabilities.Has(IMECapabilityCursorArea) {
		return
	}
	s.controller.SetIMECursorArea(area)
}

// SetContentType forwards the advisory content purpose and hints. It is a
// no-op when the platform lacks IMECapabilityContentType.
func (s *IMESession) SetContentType(purpose ContentPurpose, hints ContentHint) {
	if !s.capabilities.Has(IMECapabilityContentType) {
		return
	}
	s.controller.SetIMEContentType(purpose, hints)
}

// SetSurroundingText supplies the text around the insertion point. An invalid
// value (see IMESurroundingText.IsValid) is ignored, matching the controller
// contract, and the call is a no-op when the platform lacks
// IMECapabilitySurroundingText. The accepted value is remembered so that
// HandleDeleteSurrounding can apply byte-relative deletions and republish the
// result.
func (s *IMESession) SetSurroundingText(text IMESurroundingText) {
	if !s.capabilities.Has(IMECapabilitySurroundingText) || !text.IsValid() {
		return
	}

	s.mu.Lock()
	s.surrounding = text
	s.mu.Unlock()

	s.controller.SetIMESurroundingText(text)
}

// HandleDeleteSurrounding applies an IME request to delete bytes around the
// current insertion point. event.Before and event.After are UTF-8 byte counts,
// not rune counts. The whole request is dropped — returning false without
// deleting anything — when:
//
//   - the platform lacks IMECapabilitySurroundingText (the capability under
//     which delete-surrounding requests are delivered),
//   - either length is negative,
//   - either span runs past the stored surrounding text, or
//   - either endpoint lands in the middle of a multi-byte rune.
//
// On success the deletion is applied atomically, Cursor and Anchor are shifted
// to follow the text, and the updated surrounding text is republished through
// SetIMESurroundingText.
func (s *IMESession) HandleDeleteSurrounding(event IMEDeleteSurroundingEvent) bool {
	if !s.capabilities.Has(IMECapabilitySurroundingText) || !event.IsValid() {
		return false
	}

	next, ok := s.applyDeleteSurrounding(event)
	if !ok {
		return false
	}

	s.controller.SetIMESurroundingText(next)
	return true
}

// applyDeleteSurrounding validates event against the stored surrounding text
// and returns the updated value. It keeps all boundary arithmetic under the
// session mutex so a concurrent SetSurroundingText cannot interleave a
// half-applied deletion.
func (s *IMESession) applyDeleteSurrounding(event IMEDeleteSurroundingEvent) (IMESurroundingText, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	current := s.surrounding
	cursor := current.Cursor
	if event.Before > cursor || event.After > len(current.Text)-cursor {
		return IMESurroundingText{}, false
	}

	start := cursor - event.Before
	end := cursor + event.After
	if !isUTF8Boundary(current.Text, start) || !isUTF8Boundary(current.Text, end) {
		return IMESurroundingText{}, false
	}

	next := IMESurroundingText{
		Text:   current.Text[:start] + current.Text[end:],
		Cursor: shiftOffset(current.Cursor, start, end),
		Anchor: shiftOffset(current.Anchor, start, end),
	}
	s.surrounding = next
	return next, true
}

// shiftOffset moves an absolute byte offset across a deleted half-open span
// [start, end). Offsets before the span keep their position, offsets after it
// move left by the span width, and an endpoint inside the span collapses onto
// the new insertion point.
func shiftOffset(offset, start, end int) int {
	switch {
	case offset <= start:
		return offset
	case offset >= end:
		return offset - (end - start)
	default:
		return start
	}
}

// IsComposing reports whether a composition is currently active.
func (s *IMESession) IsComposing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.composing
}

// IsInputEnabled reports whether platform input is enabled. It returns false
// between DisableInput (or an OnIMEDisabled callback) and EnableInput.
func (s *IMESession) IsInputEnabled() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.disabled
}

// PreeditText returns the preedit text of the active composition, or the empty
// string when no composition is active.
func (s *IMESession) PreeditText() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.preedit
}

// CommittedText returns the last successfully committed string. Rejected
// commits, cancels and disables never change it.
func (s *IMESession) CommittedText() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.committed
}

// SurroundingText returns the surrounding text currently held for the
// platform, including any deletions already applied. It is the zero value when
// IMECapabilitySurroundingText is unsupported.
func (s *IMESession) SurroundingText() IMESurroundingText {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.surrounding
}

// handleCompositionStart is the EventSource.OnIMECompositionStart callback.
func (s *IMESession) handleCompositionStart() {
	s.BeginComposition()
}

// handleCompositionUpdate is the EventSource.OnIMECompositionUpdate callback.
// Stale updates after a cancel or disable are rejected by UpdateComposition.
func (s *IMESession) handleCompositionUpdate(state IMEState) {
	s.UpdateComposition(state)
}

// handleCompositionEnd is the EventSource.OnIMECompositionEnd callback. A
// composition-end without an active composition (for example after a cancel)
// is rejected by CommitComposition, so its text is never committed.
func (s *IMESession) handleCompositionEnd(committed string) {
	s.CommitComposition(committed)
}

// handlePlatformCanceled is the IMEEventSource.OnIMECanceled callback. The
// platform has already canceled its side, so the session only clears its own
// state; it must not call CancelIME back into the platform. Nothing is
// committed.
func (s *IMESession) handlePlatformCanceled() {
	s.mu.Lock()
	s.composing = false
	s.preedit = ""
	s.mu.Unlock()
}

// handlePlatformDisabled is the IMEEventSource.OnIMEDisabled callback, delivered
// on focus loss and similar transitions. It carries no text and commits
// nothing; the session merely marks input disabled and drops any composition.
func (s *IMESession) handlePlatformDisabled() {
	s.mu.Lock()
	s.disabled = true
	s.composing = false
	s.preedit = ""
	s.mu.Unlock()
}

// isUTF8Boundary reports whether offset is a valid UTF-8 rune boundary in text:
// zero, len(text), or the first byte of a rune. Callers guarantee
// 0 <= offset <= len(text).
func isUTF8Boundary(text string, offset int) bool {
	return offset == 0 || offset == len(text) || utf8.RuneStart(text[offset])
}
