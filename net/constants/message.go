package messages

import (
	"github.com/DheerendraRathor/GoTracer/models"
)

type RenderResponseCode string

const (
	RenderRequestAccepted RenderResponseCode = "RenderRequestAccepted"

	// RenderRequestTracingAlreadyInProgress is the rejection code returned when an
	// agent receives a new render request while a previous one is still running.
	RenderRequestTracingAlreadyInProgress RenderResponseCode = "RenderRequestTracingAlreadyInProgress"

	// RenderRequestRejected is an alias kept for readability at call sites that
	// only care that the request was rejected (and not why).
	RenderRequestRejected = RenderRequestTracingAlreadyInProgress
)

type WebSocketMessage struct {
	Type        string
	Data        interface{}
	OperationId string
}

type RenderRequestMessage struct {
	Type        string
	Data        models.Specification
	OperationId string
}

type RenderRequestResponseMessage struct {
	Type        string
	Code        RenderResponseCode
	OperationId string

	// CurrentOperationId identifies the render operation that is currently
	// occupying the agent when a request is rejected. It is left empty on
	// accepted responses.
	CurrentOperationId string
}

type PixelResultMessage struct {
	Type        string
	Data        models.Pixel
	OperationId string
}

type AgentStatus struct {
	Available bool
	Cores     int
}
