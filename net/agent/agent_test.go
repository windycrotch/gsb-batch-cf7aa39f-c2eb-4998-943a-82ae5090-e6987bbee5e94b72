package main

import (
	"sync"
	"testing"

	messages "github.com/DheerendraRathor/GoTracer/net/constants"
)

// TestDuplicateRequestRejection models the agent's single-render guard
// without touching the network: while OperationId is set (a render is in
// progress), a second request must be classified as a rejection carrying
// both operation identifiers; once the render ends the guard reopens.
func TestDuplicateRequestRejection(t *testing.T) {
	c := &RenderingClient{}

	decide := func(incomingID string) messages.RenderRequestResponseMessage {
		c.RenderMu.Lock()
		defer c.RenderMu.Unlock()
		if c.OperationId != "" {
			resp := messages.RenderRequestResponseMessage{
				Type:               messages.RenderRequestResponse,
				Code:               messages.RenderRequestTracingAlreadyInProgress,
				OperationId:        incomingID,
				CurrentOperationId: c.OperationId,
			}
			return resp
		}
		c.OperationId = incomingID
		return messages.RenderRequestResponseMessage{
			Type:        messages.RenderRequestResponse,
			Code:        messages.RenderRequestAccepted,
			OperationId: incomingID,
		}
	}

	first := decide("op-1")
	if first.Code != messages.RenderRequestAccepted || first.OperationId != "op-1" {
		t.Fatalf("first request should be accepted, got %+v", first)
	}

	second := decide("op-2")
	if second.Code != messages.RenderRequestTracingAlreadyInProgress {
		t.Fatalf("duplicate request should be rejected, got code %q", second.Code)
	}
	if second.OperationId != "op-2" {
		t.Fatalf("rejection must carry the rejected operation id, got %q", second.OperationId)
	}
	if second.CurrentOperationId != "op-1" {
		t.Fatalf("rejection must identify the running operation, got %q", second.CurrentOperationId)
	}

	// The render finishes and the client returns to idle.
	c.RenderMu.Lock()
	c.OperationId = ""
	c.RenderMu.Unlock()

	third := decide("op-3")
	if third.Code != messages.RenderRequestAccepted || third.OperationId != "op-3" {
		t.Fatalf("post-completion request should be accepted, got %+v", third)
	}
}

// TestFreezeGuardsWrites ensures a frozen client never writes to the socket.
func TestFreezeGuardsWrites(t *testing.T) {
	c := &RenderingClient{}
	// No connection set: a non-frozen write would panic on a nil conn, while a
	// frozen write must short-circuit and return errFrozen before touching it.
	if !c.markFrozen() {
		t.Fatal("first markFrozen should report a state change")
	}
	if c.markFrozen() {
		t.Fatal("second markFrozen should report no state change")
	}
	if err := c.writeJSON(struct{}{}); err != errFrozen {
		t.Fatalf("frozen writeJSON returned %v, want errFrozen", err)
	}
	if err := c.writeControl(0, nil); err != errFrozen {
		t.Fatalf("frozen writeControl returned %v, want errFrozen", err)
	}
}

// TestAgentStatusAvailability checks the busy/available bookkeeping that backs
// the /status endpoint.
func TestAgentStatusAvailability(t *testing.T) {
	busyMu.Lock()
	busy = false
	activeConn = nil
	busyMu.Unlock()

	busyMu.Lock()
	available := activeConn == nil && !busy
	busyMu.Unlock()
	if !available {
		t.Fatal("fresh agent should be available")
	}

	var wg sync.WaitGroup
	wg.Add(1)
	busyMu.Lock()
	busy = true
	busyMu.Unlock()
	busyMu.Lock()
	available = activeConn == nil && !busy
	busyMu.Unlock()
	if available {
		t.Fatal("agent with an active render must not report available")
	}
	wg.Done()
	wg.Wait()

	busyMu.Lock()
	busy = false
	busyMu.Unlock()
}
