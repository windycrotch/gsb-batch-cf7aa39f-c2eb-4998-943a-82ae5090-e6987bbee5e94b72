package cmd

// Job states carried in Status.State. Empty on legacy progress messages, so
// older clients can keep ignoring it.
const (
	stateQueued    = "queued"
	stateProbing   = "probing"
	stateRunning   = "running"
	stateComplete  = "complete"
	stateFailed    = "failed"
	stateCancelled = "cancelled"
	stateNotFound  = "not_found"
)

// Message payload from client.
//
// Type/Input/Output/Payload are the original ffmpegd contract. ClientID and ID
// are optional additions: a client that sends a stable ClientID can reconnect
// and claim its earlier jobs, while ID correlates every status message with
// the encode it belongs to. Clients that omit them keep working: the server
// assigns both and treats a bare "cancel" as applying to the connection's own
// latest active job.
type Message struct {
	Type     string `json:"type"`
	Input    string `json:"input"`
	Output   string `json:"output"`
	Payload  string `json:"payload"`
	ClientID string `json:"clientId,omitempty"`
	ID       string `json:"id,omitempty"`
}

// Status is the response to a client. The original fields keep their meaning;
// ID/State are additive and omitted by nothing a legacy client depends on.
type Status struct {
	ID        string  `json:"id,omitempty"`
	State     string  `json:"state,omitempty"`
	Percent   float64 `json:"percent"`
	Speed     string  `json:"speed"`
	FPS       float64 `json:"fps"`
	Err       string  `json:"err,omitempty"`
	Cancelled bool    `json:"cancelled,omitempty"`
}

// JobsResponse answers an ID-less "query" with every job the requesting client
// owns, newest first.
type JobsResponse struct {
	Type string   `json:"type"`
	Jobs []Status `json:"jobs"`
}

// FilesResponse http response for files endpoint.
type FilesResponse struct {
	Cwd     string   `json:"cwd"`
	Folders []string `json:"folders"`
	Files   []file   `json:"files"`
}

type file struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}
