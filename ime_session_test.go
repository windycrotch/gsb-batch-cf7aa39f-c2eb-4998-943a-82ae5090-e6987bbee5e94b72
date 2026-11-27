// Copyright 2026 The gogpu Authors
// SPDX-License-Identifier: MIT

package gpucontext

import (
	"sync"
	"sync/atomic"
	"testing"
)

// recordingIMEController is an IMEController that records every platform call.
// Its own mutex makes concurrent use safe under -race; the session is required
// never to touch its fields directly.
type recordingIMEController struct {
	mu sync.Mutex

	caps        IMECapabilities
	enabled     []bool
	cursorAreas []IMECursorArea
	content     []struct {
		purpose ContentPurpose
		hints   ContentHint
	}
	surrounding []IMESurroundingText
	cancels     int
}

func (c *recordingIMEController) SetIMEEnabled(enabled bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.enabled = append(c.enabled, enabled)
}

func (c *recordingIMEController) SetIMECursorArea(area IMECursorArea) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cursorAreas = append(c.cursorAreas, area)
}

func (c *recordingIMEController) SetIMEContentType(purpose ContentPurpose, hints ContentHint) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.content = append(c.content, struct {
		purpose ContentPurpose
		hints   ContentHint
	}{purpose, hints})
}

func (c *recordingIMEController) SetIMESurroundingText(text IMESurroundingText) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.surrounding = append(c.surrounding, text)
}

func (c *recordingIMEController) CancelIME() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cancels++
}

func (c *recordingIMEController) IMECapabilities() IMECapabilities {
	return c.caps
}

func (c *recordingIMEController) snapshot() (cancels int, enabled []bool, surrounding []IMESurroundingText,
	cursorAreas []IMECursorArea, contentCount int,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	enabled = append([]bool(nil), c.enabled...)
	surrounding = append([]IMESurroundingText(nil), c.surrounding...)
	cursorAreas = append([]IMECursorArea(nil), c.cursorAreas...)
	return c.cancels, enabled, surrounding, cursorAreas, len(c.content)
}

// capturingIMEEventSource is an EventSource plus IMEEventSource that stores the
// registered callbacks so tests can fire platform events by hand.
type capturingIMEEventSource struct {
	NullEventSource

	mu sync.Mutex

	onStart             func()
	onUpdate            func(IMEState)
	onEnd               func(string)
	onCanceled          func()
	onDisabled          func()
	onDeleteSurrounding func(IMEDeleteSurroundingEvent)
}

func (e *capturingIMEEventSource) OnIMECompositionStart(fn func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.onStart = fn
}

func (e *capturingIMEEventSource) OnIMECompositionUpdate(fn func(IMEState)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.onUpdate = fn
}

func (e *capturingIMEEventSource) OnIMECompositionEnd(fn func(string)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.onEnd = fn
}

func (e *capturingIMEEventSource) OnIMECanceled(fn func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.onCanceled = fn
}

func (e *capturingIMEEventSource) OnIMEDisabled(fn func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.onDisabled = fn
}

func (e *capturingIMEEventSource) OnIMEDeleteSurrounding(fn func(IMEDeleteSurroundingEvent)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.onDeleteSurrounding = fn
}

func fullCapabilities() IMECapabilities {
	return IMECapabilityCursorArea | IMECapabilityContentType | IMECapabilitySurroundingText
}

func TestIMESessionCommitHappyPath(t *testing.T) {
	controller := &recordingIMEController{caps: fullCapabilities()}
	var commits []string
	session := NewIMESession(controller, nil, WithCommitHandler(func(text string) {
		commits = append(commits, text)
	}))

	if session.IsComposing() {
		t.Fatal("a new session must not be composing")
	}
	if !session.BeginComposition() {
		t.Fatal("the first BeginComposition must be accepted")
	}
	if session.BeginComposition() {
		t.Fatal("a second BeginComposition while composing must be rejected")
	}

	state := IMEState{
		Composing:       true,
		CompositionText: "ni",
		Cursor:          IMETextRange{Start: 2, End: 2},
	}
	if !session.UpdateComposition(state) {
		t.Fatal("an update during composition must be accepted")
	}
	if got := session.PreeditText(); got != "ni" {
		t.Fatalf("PreeditText() = %q, want %q", got, "ni")
	}

	// An invalid state must be dropped without changing the stored preedit.
	bad := IMEState{
		Composing:       true,
		CompositionText: "你", // single 3-byte rune; byte offset 1 is mid-rune.
		Cursor:          IMETextRange{Start: 1, End: 1},
	}
	if bad.IsValid() {
		t.Fatal("test setup: expected an invalid IMEState")
	}
	if session.UpdateComposition(bad) {
		t.Fatal("an invalid update must be rejected")
	}
	if got := session.PreeditText(); got != "ni" {
		t.Fatalf("rejected update changed preedit to %q", got)
	}

	if !session.CommitComposition("你好") {
		t.Fatal("the commit ending the active composition must be accepted")
	}
	if got := session.CommittedText(); got != "你好" {
		t.Fatalf("CommittedText() = %q, want %q", got, "你好")
	}
	if session.IsComposing() || session.PreeditText() != "" {
		t.Fatal("commit must leave no active composition or preedit")
	}
	if len(commits) != 1 || commits[0] != "你好" {
		t.Fatalf("commit handler saw %v, want [你好]", commits)
	}
}

func TestIMESessionRejectsCommitWithoutCompositionAndDuplicates(t *testing.T) {
	controller := &recordingIMEController{caps: fullCapabilities()}
	var handlerCalls int
	session := NewIMESession(controller, nil, WithCommitHandler(func(string) {
		handlerCalls++
	}))

	if session.CommitComposition("late") {
		t.Fatal("a commit without BeginComposition must be rejected")
	}
	if got := session.CommittedText(); got != "" {
		t.Fatalf("rejected commit wrote %q", got)
	}

	session.BeginComposition()
	if !session.CommitComposition("first") {
		t.Fatal("the first commit must be accepted")
	}
	if session.CommitComposition("second") {
		t.Fatal("a duplicate commit after the composition ended must be rejected")
	}
	if got := session.CommittedText(); got != "first" {
		t.Fatalf("duplicate commit overwrote committed text: %q", got)
	}
	if handlerCalls != 1 {
		t.Fatalf("commit handler invoked %d times, want 1", handlerCalls)
	}
}

func TestIMESessionLateUpdateAfterCancelIsIgnored(t *testing.T) {
	controller := &recordingIMEController{caps: fullCapabilities()}
	session := NewIMESession(controller, nil)

	session.BeginComposition()
	if !session.UpdateComposition(IMEState{Composing: true, CompositionText: "pin"}) {
		t.Fatal("the in-flight update must be accepted")
	}

	if !session.CancelComposition() {
		t.Fatal("cancelling an active composition must report true")
	}
	if session.IsComposing() || session.PreeditText() != "" {
		t.Fatal("cancel must clear the composition and preedit")
	}
	if got := session.CommittedText(); got != "" {
		t.Fatalf("cancel must not commit preedit, found %q", got)
	}
	cancels, _, _, _, _ := controller.snapshot()
	if cancels != 1 {
		t.Fatalf("CancelIME called %d times, want 1", cancels)
	}

	// A second cancel has nothing active and must not reach the platform.
	if session.CancelComposition() {
		t.Fatal("cancelling without an active composition must report false")
	}
	cancels, _, _, _, _ = controller.snapshot()
	if cancels != 1 {
		t.Fatalf("idle CancelComposition called the platform; cancels=%d", cancels)
	}

	// The late update must not resurrect the composition or surface as text.
	if session.UpdateComposition(IMEState{Composing: true, CompositionText: "yin"}) {
		t.Fatal("a late update after cancel must be rejected")
	}
	if session.IsComposing() {
		t.Fatal("a late update must not re-enter the composing state")
	}
	if session.PreeditText() != "" || session.CommittedText() != "" {
		t.Fatal("a late update must not store preedit or committed text")
	}
	if session.CommitComposition("yin") {
		t.Fatal("a late composition-end after cancel must not commit")
	}

	// A fresh composition after the cancel works normally.
	if !session.BeginComposition() {
		t.Fatal("BeginComposition after a cancel must start a new composition")
	}
}

func TestIMESessionPlatformCanceledCallbackClearsStateWithoutCommit(t *testing.T) {
	controller := &recordingIMEController{caps: fullCapabilities()}
	source := &capturingIMEEventSource{}
	var commits []string
	session := NewIMESession(controller, source, WithCommitHandler(func(text string) {
		commits = append(commits, text)
	}))

	source.onStart()
	source.onUpdate(IMEState{Composing: true, CompositionText: "あ"})
	source.onCanceled() // platform-initiated cancellation.

	if session.IsComposing() || session.PreeditText() != "" {
		t.Fatal("the OnIMECanceled callback must clear composition state")
	}
	cancels, _, _, _, _ := controller.snapshot()
	if cancels != 0 {
		t.Fatal("a platform cancel must not call CancelIME back into the platform")
	}

	// A composition-end racing in after the platform cancel is stale.
	source.onEnd("あ")
	if session.CommittedText() != "" || len(commits) != 0 {
		t.Fatal("preedit must never be committed after a platform cancel")
	}
}

func TestIMESessionDisableInputAndFocusLoss(t *testing.T) {
	controller := &recordingIMEController{caps: fullCapabilities()}
	source := &capturingIMEEventSource{}
	var commits []string
	session := NewIMESession(controller, source, WithCommitHandler(func(text string) {
		commits = append(commits, text)
	}))

	// Explicit disable while a composition is active drops the preedit.
	session.BeginComposition()
	session.UpdateComposition(IMEState{Composing: true, CompositionText: "pinyin"})
	session.DisableInput()

	if session.IsInputEnabled() {
		t.Fatal("DisableInput must report input as disabled")
	}
	if session.IsComposing() || session.PreeditText() != "" {
		t.Fatal("disabling must abandon the in-flight composition without text")
	}
	_, enabled, _, _, _ := controller.snapshot()
	if len(enabled) != 1 || enabled[0] {
		t.Fatalf("DisableInput must call SetIMEEnabled(false), got %v", enabled)
	}
	if session.BeginComposition() {
		t.Fatal("a composition must not start while input is disabled")
	}
	if session.UpdateComposition(IMEState{Composing: true, CompositionText: "late"}) {
		t.Fatal("an update while disabled must be rejected")
	}
	if session.CommitComposition("late") {
		t.Fatal("a commit while disabled must be rejected")
	}
	if len(commits) != 0 {
		t.Fatal("disabled input must never deliver commits")
	}

	session.EnableInput()
	if !session.IsInputEnabled() {
		t.Fatal("EnableInput must report input as enabled")
	}
	_, enabled, _, _, _ = controller.snapshot()
	if len(enabled) != 2 || !enabled[1] {
		t.Fatalf("EnableInput must call SetIMEEnabled(true), got %v", enabled)
	}
	if !session.BeginComposition() {
		t.Fatal("a composition must start again after re-enabling")
	}

	// Platform-initiated disable (focus loss) behaves the same.
	session.UpdateComposition(IMEState{Composing: true, CompositionText: "z"})
	source.onDisabled()
	if session.IsInputEnabled() || session.IsComposing() {
		t.Fatal("the OnIMEDisabled callback must disable input and drop composition")
	}
	if session.PreeditText() != "" || session.CommittedText() != "" {
		t.Fatal("focus loss must not commit preedit text")
	}
}

func TestIMESessionDeleteSurroundingRespectsUTF8ByteBoundaries(t *testing.T) {
	// "ab你cd": bytes a=0 b=1 你=[2,5) c=5 d=6, cursor between 你 and c.
	initial := IMESurroundingText{Text: "ab你cd", Cursor: 5, Anchor: 5}

	t.Run("valid multibyte deletion", func(t *testing.T) {
		controller := &recordingIMEController{caps: IMECapabilitySurroundingText}
		source := &capturingIMEEventSource{}
		session := NewIMESession(controller, source)
		session.SetSurroundingText(initial)

		// Delete one rune before (你, 3 bytes) and one byte after (c).
		event := IMEDeleteSurroundingEvent{Before: 3, After: 1}
		source.onDeleteSurrounding(event) // fires the wired session callback
		got := session.SurroundingText()
		if got.Text != "abd" || got.Cursor != 2 || got.Anchor != 2 {
			t.Fatalf("surrounding after delete = %+v, want text=abd cursor=2", got)
		}
		_, _, published, _, _ := controller.snapshot()
		last := published[len(published)-1]
		if last.Text != "abd" || last.Cursor != 2 {
			t.Fatalf("republished surrounding = %+v", last)
		}
	})

	t.Run("mid rune before is dropped whole", func(t *testing.T) {
		controller := &recordingIMEController{caps: IMECapabilitySurroundingText}
		session := NewIMESession(controller, nil)
		session.SetSurroundingText(initial)

		// Start offset 5-2=3 lands inside 你: nothing may be deleted.
		if session.HandleDeleteSurrounding(IMEDeleteSurroundingEvent{Before: 2}) {
			t.Fatal("a deletion starting inside a rune must be rejected")
		}
		if got := session.SurroundingText(); got != initial {
			t.Fatalf("rejected request changed surrounding text to %+v", got)
		}
	})

	t.Run("mid rune after is dropped whole", func(t *testing.T) {
		controller := &recordingIMEController{caps: IMECapabilitySurroundingText}
		session := NewIMESession(controller, nil)
		session.SetSurroundingText(initial)

		// With the cursor at offset 2 (just before 你), After=1 ends at
		// offset 3, inside the 3-byte rune: the whole request must be dropped.
		preRune := IMESurroundingText{Text: "ab你cd", Cursor: 2, Anchor: 2}
		session.SetSurroundingText(preRune)
		if session.HandleDeleteSurrounding(IMEDeleteSurroundingEvent{After: 1}) {
			t.Fatal("a deletion ending inside a rune must be rejected")
		}
		if got := session.SurroundingText(); got != preRune {
			t.Fatalf("rejected request changed surrounding text to %+v", got)
		}
	})

	t.Run("out of range lengths are dropped", func(t *testing.T) {
		controller := &recordingIMEController{caps: IMECapabilitySurroundingText}
		session := NewIMESession(controller, nil)
		session.SetSurroundingText(initial)

		if session.HandleDeleteSurrounding(IMEDeleteSurroundingEvent{Before: 6}) {
			t.Fatal("deleting more bytes than exist before the cursor must fail")
		}
		if session.HandleDeleteSurrounding(IMEDeleteSurroundingEvent{After: 3}) {
			t.Fatal("deleting more bytes than exist after the cursor must fail")
		}
		if session.HandleDeleteSurrounding(IMEDeleteSurroundingEvent{Before: -1}) {
			t.Fatal("a negative length must fail")
		}
		if got := session.SurroundingText(); got != initial {
			t.Fatalf("rejected requests changed surrounding text to %+v", got)
		}
	})

	t.Run("anchor shifts with the text", func(t *testing.T) {
		controller := &recordingIMEController{caps: IMECapabilitySurroundingText}
		session := NewIMESession(controller, nil)
		selected := IMESurroundingText{Text: "ab你cd", Cursor: 5, Anchor: 0}
		session.SetSurroundingText(selected)

		// Delete "cd" after the cursor (2 bytes); the anchor stays at 0 and
		// the cursor moves 5 -> 5 (no bytes before it were removed).
		if !session.HandleDeleteSurrounding(IMEDeleteSurroundingEvent{After: 2}) {
			t.Fatal("the valid deletion must be accepted")
		}
		got := session.SurroundingText()
		if got.Text != "ab你" || got.Cursor != 5 || got.Anchor != 0 {
			t.Fatalf("anchor/cursor after delete = %+v", got)
		}
	})

	t.Run("zero lengths republish unchanged text", func(t *testing.T) {
		controller := &recordingIMEController{caps: IMECapabilitySurroundingText}
		session := NewIMESession(controller, nil)
		session.SetSurroundingText(initial)
		before := len(controller.surrounding)

		if !session.HandleDeleteSurrounding(IMEDeleteSurroundingEvent{}) {
			t.Fatal("a zero-length request is valid and must succeed")
		}
		if got := session.SurroundingText(); got != initial {
			t.Fatalf("zero-length deletion changed text to %+v", got)
		}
		if len(controller.surrounding) != before+1 {
			t.Fatal("a zero-length request must still republish surrounding text")
		}
	})
}

func TestIMESessionConcurrentCancelAndUpdate(t *testing.T) {
	const iterations = 200
	for range iterations {
		controller := &recordingIMEController{caps: fullCapabilities()}
		session := NewIMESession(controller, nil)
		session.BeginComposition()
		session.UpdateComposition(IMEState{Composing: true, CompositionText: "x"})

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			session.CancelComposition()
		}()
		go func() {
			defer wg.Done()
			session.UpdateComposition(IMEState{Composing: true, CompositionText: "y"})
		}()
		wg.Wait()

		// Deterministic end state regardless of which goroutine won the mutex.
		if session.IsComposing() {
			t.Fatal("after cancel/update racing, the composition must be inactive")
		}
		if session.CommittedText() != "" {
			t.Fatal("neither cancel nor update may commit text")
		}
		if got := session.PreeditText(); got != "" && got != "y" {
			t.Fatalf("unexpected preedit %q: only the stale-update value or empty are possible", got)
		}
		cancels, _, _, _, _ := controller.snapshot()
		if cancels != 1 {
			t.Fatalf("exactly one platform cancel expected, got %d", cancels)
		}

		// The session stays usable and rejects the now-late update.
		if session.UpdateComposition(IMEState{Composing: true, CompositionText: "z"}) {
			t.Fatal("an update after the raced cancel must remain rejected")
		}
	}
}

func TestIMESessionConcurrentCommitAndCancel(t *testing.T) {
	const iterations = 200
	for range iterations {
		controller := &recordingIMEController{caps: fullCapabilities()}
		var commitCount atomic.Int32
		session := NewIMESession(controller, nil, WithCommitHandler(func(string) {
			commitCount.Add(1)
		}))
		session.BeginComposition()

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			session.CommitComposition("done")
		}()
		go func() {
			defer wg.Done()
			session.CancelComposition()
		}()
		wg.Wait()

		if session.IsComposing() {
			t.Fatal("the composition must end whichever call wins")
		}
		if commitCount.Load() > 1 {
			t.Fatal("at most one of the racing calls may commit")
		}
		switch got := session.CommittedText(); got {
		case "", "done":
			// Empty means cancel won; "done" means commit won.
		default:
			t.Fatalf("unexpected committed text %q", got)
		}
	}
}

func TestIMESessionMissingCapabilitiesDegradeToNoOps(t *testing.T) {
	// No capability bits: every optional operation must be silently ignored.
	controller := &recordingIMEController{}
	source := &capturingIMEEventSource{}
	session := NewIMESession(controller, source)

	session.SetCursorArea(IMECursorArea{X: 1, Y: 2, Width: 3, Height: 4})
	session.SetContentType(ContentPurposeEmail, ContentHintSpellcheck)
	session.SetSurroundingText(IMESurroundingText{Text: "abc", Cursor: 1, Anchor: 1})
	if session.HandleDeleteSurrounding(IMEDeleteSurroundingEvent{Before: 1}) {
		t.Fatal("delete-surrounding without the capability must be a no-op failure")
	}
	if got := session.SurroundingText(); got != (IMESurroundingText{}) {
		t.Fatalf("surrounding text must not be tracked without the capability: %+v", got)
	}

	_, enabled, surrounding, cursorAreas, contentCount := controller.snapshot()
	if len(cursorAreas) != 0 || contentCount != 0 || len(surrounding) != 0 {
		t.Fatal("optional operations must not reach a controller lacking the capabilities")
	}

	// Baseline operations still work and reach the platform.
	session.DisableInput()
	session.EnableInput()
	session.BeginComposition()
	session.CancelComposition()
	cancels, enabled, _, _, _ := controller.snapshot()
	if len(enabled) != 2 || enabled[0] || !enabled[1] {
		t.Fatalf("enable/disable is baseline and must be forwarded, got %v", enabled)
	}
	if cancels != 1 {
		t.Fatalf("cancel is baseline and must be forwarded, got %d cancels", cancels)
	}

	// Wiring without an IMEEventSource must not panic either.
	session = NewIMESession(&recordingIMEController{}, nil)
	if !session.IsInputEnabled() {
		t.Fatal("a session without an event source still tracks its own state")
	}
}

func TestIMESessionWiresCompositionCallbacksEndToEnd(t *testing.T) {
	controller := &recordingIMEController{caps: fullCapabilities()}
	source := &capturingIMEEventSource{}
	var commits []string
	session := NewIMESession(controller, source, WithCommitHandler(func(text string) {
		commits = append(commits, text)
	}))

	source.onStart()
	if !session.IsComposing() {
		t.Fatal("the start callback must begin a composition")
	}
	source.onUpdate(IMEState{Composing: true, CompositionText: "wo"})
	if got := session.PreeditText(); got != "wo" {
		t.Fatalf("preedit from callback = %q", got)
	}
	source.onEnd("我")
	if got := session.CommittedText(); got != "我" {
		t.Fatalf("committed from end callback = %q", got)
	}
	if len(commits) != 1 || commits[0] != "我" {
		t.Fatalf("handler saw %v, want [我]", commits)
	}
}

func TestIMESessionInvalidSurroundingTextIsIgnored(t *testing.T) {
	controller := &recordingIMEController{caps: IMECapabilitySurroundingText}
	session := NewIMESession(controller, nil)

	// Cursor inside a multi-byte rune: invalid per IMESurroundingText.IsValid.
	bad := IMESurroundingText{Text: "ab你cd", Cursor: 3, Anchor: 3}
	if bad.IsValid() {
		t.Fatal("test setup: expected invalid surrounding text")
	}
	session.SetSurroundingText(bad)
	if got := session.SurroundingText(); got != (IMESurroundingText{}) {
		t.Fatalf("invalid surrounding text must not be stored: %+v", got)
	}
	_, _, published, _, _ := controller.snapshot()
	if len(published) != 0 {
		t.Fatal("invalid surrounding text must not reach the controller")
	}
}

func TestNewIMESessionRequiresController(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("NewIMESession with a nil controller must panic")
		}
	}()
	NewIMESession(nil, nil)
}
