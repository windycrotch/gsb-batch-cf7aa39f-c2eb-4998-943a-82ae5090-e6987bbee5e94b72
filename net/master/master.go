package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io/ioutil"
	"log"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/DheerendraRathor/GoTracer/models"
	messages "github.com/DheerendraRathor/GoTracer/net/constants"
	"github.com/DheerendraRathor/GoTracer/utils"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"gopkg.in/cheggaaa/pb.v1"
)

const (
	// pingPeriod is how often the master pings an agent.
	pingPeriod = 15 * time.Second
	// pongWait is the maximum silence tolerated from an agent; any read
	// (pong included) refreshes the read deadline.
	defaultPongWait = 45 * time.Second
	writeWait       = 10 * time.Second
	// dialTimeout bounds the initial websocket dial to each agent.
	dialTimeout = 10 * time.Second
)

// pongWait returns the heartbeat timeout. GOTRACER_PONG_WAIT (a Go duration,
// e.g. "5s") overrides the production default for testing.
func pongWait() time.Duration {
	if raw := os.Getenv("GOTRACER_PONG_WAIT"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return defaultPongWait
}

var renderSpecFile string
var agentsFile string

func init() {
	flag.StringVar(&renderSpecFile, "spec", "sample_world.json", "Name of JSON file containing rendering spec")
	flag.StringVar(&agentsFile, "agents", "agents.json", "Name of JSON file containing list of agents")
}

// patchState is the lifecycle of a patch owned by the master.
type patchState int

const (
	patchPending  patchState = iota // not assigned yet
	patchAssigned                   // owned by a live agent, render running
	patchDone                       // every pixel of the patch has been written
)

// Patch describes one column strip of the image and which agent (if any)
// currently owns it. Bounds are stored in final image coordinates and follow
// the existing [x0, y0, x1, y1] semantics with x0 <= x < x1 and
// y0 <= y < y1: x selects the image column and y the image row.
type Patch struct {
	X0, Y0, X1, Y1 int
	State          patchState
	AssignedTo     string // agent URL while State == patchAssigned
	OperationId    string // operation id of the render covering this patch
	Attempts       int    // number of times this patch has been dispatched
}

// maxPatchAttempts bounds reassignment attempts for a single patch. Hitting it
// means agents keep failing on the same work, which must be a hard error
// instead of an endless requeue loop.
const maxPatchAttempts = 10

// PixelCount is the number of pixels covered by this patch.
func (p *Patch) PixelCount() int {
	return (p.X1 - p.X0) * (p.Y1 - p.Y0)
}

// contains reports whether image pixel (x=column, y=row) falls inside the
// patch bounds under x0 <= x < x1 and y0 <= y < y1.
func (p *Patch) contains(x, y int) bool {
	return x >= p.X0 && x < p.X1 && y >= p.Y0 && y < p.Y1
}

// AgentConn is the master-side handle for one connected agent.
type AgentConn struct {
	URL   string
	Cores int
	Conn  *websocket.Conn

	writeMu sync.Mutex
	alive   bool

	// patch is the patch this agent is currently rendering, or nil when idle.
	// It is read by the per-connection watchdog goroutine and written by the
	// orchestrator, so all access goes through the atomic helper methods.
	patch atomic.Pointer[Patch]
}

func (a *AgentConn) currentPatch() *Patch {
	return a.patch.Load()
}

func (a *AgentConn) setPatch(p *Patch) {
	a.patch.Store(p)
}

func (a *AgentConn) writeJSON(v interface{}) error {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	_ = a.Conn.SetWriteDeadline(time.Now().Add(writeWait))
	return a.Conn.WriteJSON(v)
}

func (a *AgentConn) writeControl(messageType int, data []byte) error {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	return a.Conn.WriteControl(messageType, data, time.Now().Add(writeWait))
}

// agentEvent is everything a per-connection goroutine can report to the
// single orchestrator. All image mutation and patch bookkeeping happens in
// the orchestrator, so no two agents can ever write the same pixel.
type agentEvent struct {
	agent *AgentConn
	kind  string // "response", "pixel", "completed", "failed"
	err   error

	operationId string
	code        messages.RenderResponseCode
	pixel       models.Pixel
}

// reader pumps one agent's websocket until it disconnects, misbehaves or
// goes silent for longer than the heartbeat timeout. Any inbound frame
// (pixel, control pong, response) counts as a sign of life, so a busy agent
// streaming pixels is never mistaken for a dead one.
func reader(agent *AgentConn, events chan<- agentEvent, done <-chan struct{}) {
	// Unix-nano timestamp of the most recent inbound frame, shared with the
	// watchdog goroutine. Access is atomic to avoid a data race.
	var lastFrameNano atomic.Int64
	lastFrameNano.Store(time.Now().UnixNano())
	touch := func() { lastFrameNano.Store(time.Now().UnixNano()) }
	silentFor := func() time.Duration {
		return time.Since(time.Unix(0, lastFrameNano.Load()))
	}

	// Control pongs also prove liveness; Gorilla invokes this handler on
	// pong frames and then returns control to ReadMessage.
	agent.Conn.SetPongHandler(func(string) error {
		touch()
		return nil
	})

	watchdogStop := make(chan struct{})
	var watchdogWg sync.WaitGroup
	watchdogWg.Add(1)
	go func() {
		defer watchdogWg.Done()
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				// An idle agent has no application frames to send. It is kept
				// alive by the ping/pong exchange driven from pingLoop, so
				// only time out an agent that actually holds a patch and has
				// gone silent mid-render.
				if agent.currentPatch() == nil {
					touch()
					continue
				}
				if silentFor() > pongWait() {
					_ = agent.Conn.Close()
					return
				}
			case <-watchdogStop:
				return
			case <-done:
				return
			}
		}
	}()

	for {
		_, rawMsg, err := agent.Conn.ReadMessage()
		if err != nil {
			close(watchdogStop)
			watchdogWg.Wait()
			// Distinguish a heartbeat timeout (no frame for too long) from a
			// genuine transport error for a clearer log message.
			reason := err
			if silentFor() > pongWait() {
				reason = fmt.Errorf("heartbeat timeout: no frame received for %s: %w", pongWait(), err)
			}
			select {
			case events <- agentEvent{agent: agent, kind: "failed", err: reason}:
			case <-done:
			}
			return
		}
		touch()

		var envelope messages.WebSocketMessage
		if err := json.Unmarshal(rawMsg, &envelope); err != nil {
			select {
			case events <- agentEvent{agent: agent, kind: "failed",
				err: fmt.Errorf("invalid message from agent: %w", err)}:
			case <-done:
			}
			return
		}

		switch envelope.Type {
		case messages.RenderRequestResponse:
			var resp messages.RenderRequestResponseMessage
			if err := json.Unmarshal(rawMsg, &resp); err != nil {
				select {
				case events <- agentEvent{agent: agent, kind: "failed", err: err}:
				case <-done:
				}
				return
			}
			select {
			case events <- agentEvent{
				agent: agent, kind: "response",
				operationId: resp.OperationId, code: resp.Code,
			}:
			case <-done:
				return
			}

		case messages.PixelResult:
			var msg messages.PixelResultMessage
			if err := json.Unmarshal(rawMsg, &msg); err != nil {
				select {
				case events <- agentEvent{agent: agent, kind: "failed", err: err}:
				case <-done:
				}
				return
			}
			select {
			case events <- agentEvent{
				agent: agent, kind: "pixel",
				operationId: msg.OperationId, pixel: msg.Data,
			}:
			case <-done:
				return
			}

		case messages.RenderingCompleted:
			select {
			case events <- agentEvent{
				agent: agent, kind: "completed",
				operationId: envelope.OperationId,
			}:
			case <-done:
				return
			}

		default:
			// Unknown message types are ignored; they cannot corrupt the image.
		}
	}
}

// pingLoop keeps the websocket alive and reports an agent as failed if a
// ping frame cannot be written (the connection is broken). Read-side
// heartbeat timeouts are enforced by the frame-arrival watchdog in reader.
func pingLoop(agent *AgentConn, events chan<- agentEvent, done <-chan struct{}) {
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if err := agent.writeControl(websocket.PingMessage, []byte("master-ping")); err != nil {
				select {
				case events <- agentEvent{agent: agent, kind: "failed",
					err: fmt.Errorf("heartbeat write failed: %w", err)}:
				case <-done:
				}
				return
			}
		case <-done:
			return
		}
	}
}

// buildPatches cuts the image into one column strip per connected agent,
// weighted by the agent's core count. The strips are disjoint and cover the
// full [0, width) x [0, height) pixel range without gaps or overlaps.
func buildPatches(width, height int, agents []*AgentConn) []*Patch {
	totalCores := 0
	for _, a := range agents {
		totalCores += a.Cores
	}
	if totalCores <= 0 {
		totalCores = len(agents)
	}

	patches := make([]*Patch, 0, len(agents))
	x0 := 0
	for idx, agent := range agents {
		if x0 >= width {
			break
		}
		x1 := x0
		if idx == len(agents)-1 || x0+1 == width {
			x1 = width // last strip absorbs any rounding remainder
		} else {
			x1 = x0 + (width*agent.Cores)/totalCores
			if x1 <= x0 {
				x1 = x0 + 1
			}
			if x1 > width {
				x1 = width
			}
		}
		patches = append(patches, &Patch{
			X0: x0, Y0: 0, X1: x1, Y1: height,
			State: patchPending,
		})
		x0 = x1
	}
	return patches
}

func connectAgents(agentURLs []string) []*AgentConn {
	httpClient := &http.Client{Timeout: 30 * time.Second}
	dialer := websocket.Dialer{
		HandshakeTimeout: dialTimeout,
	}

	connected := make([]*AgentConn, 0, len(agentURLs))
	for _, url := range agentURLs {
		statusURL := fmt.Sprintf("http://%s/status", url)
		response, err := httpClient.Get(statusURL)
		if err != nil {
			log.Printf("Agent '%s' is unavailable: %s", url, err)
			continue
		}
		var status messages.AgentStatus
		decodeErr := json.NewDecoder(response.Body).Decode(&status)
		response.Body.Close()
		if decodeErr != nil {
			log.Printf("Agent '%s' returned an invalid status: %s", url, decodeErr)
			continue
		}
		if !status.Available {
			log.Printf("Agent '%s' is busy, skipping", url)
			continue
		}

		conn, _, err := dialer.Dial(fmt.Sprintf("ws://%s", url), nil)
		if err != nil {
			log.Printf("Unable to dial agent '%s': %s", url, err)
			continue
		}

		agent := &AgentConn{
			URL:   url,
			Cores: status.Cores,
			Conn:  conn,
			alive: true,
		}
		connected = append(connected, agent)
		log.Printf("Connected to agent '%s' with %d core(s)", url, status.Cores)
	}
	return connected
}

// run drives the whole render and returns an error if a complete image could
// not be produced. It is single-threaded by design: the orchestrator is the
// only goroutine that touches patches or the output image.
func run(env *models.Specification, agentURLs []string) error {
	width, height := env.Image.Width, env.Image.Height
	totalPixels := width * height

	agents := connectAgents(agentURLs)
	if len(agents) == 0 {
		return errors.New("unable to connect to any agent; no render can be started")
	}

	patches := buildPatches(width, height, agents)

	pngImage := image.NewRGBA(image.Rect(0, 0, width, height))
	// covered marks pixels already written to the final image. It is the
	// guarantee that a reassigned patch can never overwrite pixels owned by
	// another live render and lets us verify full coverage at the end.
	covered := make([]bool, totalPixels)
	coveredCount := 0
	skippedWrites := 0 // pixels a reassigned render re-sent after an earlier attempt

	progressBar := pb.StartNew(totalPixels)
	progressBar.ShowFinalTime = true
	progressBar.ShowTimeLeft = false

	events := make(chan agentEvent, 256)
	done := make(chan struct{})
	var pumpWg sync.WaitGroup
	var fatalErr error

	for _, agent := range agents {
		pumpWg.Add(2)
		go func(a *AgentConn) {
			defer pumpWg.Done()
			reader(a, events, done)
		}(agent)
		go func(a *AgentConn) {
			defer pumpWg.Done()
			pingLoop(a, events, done)
		}(agent)
	}

	// assign sends every pending patch to an idle, live agent.
	assign := func() {
		idle := make([]*AgentConn, 0)
		for _, a := range agents {
			if a.alive && a.currentPatch() == nil {
				idle = append(idle, a)
			}
		}
		next := 0
		for _, patch := range patches {
			if patch.State != patchPending || next >= len(idle) {
				continue
			}
			if patch.Attempts >= maxPatchAttempts {
				fatalErr = fmt.Errorf(
					"patch [x0=%d, y0=%d, x1=%d, y1=%d] has failed %d times; giving up",
					patch.X0, patch.Y0, patch.X1, patch.Y1, patch.Attempts)
				return
			}
			agent := idle[next]
			next++

			opID, _ := uuid.NewRandom()
			patch.OperationId = opID.String()
			patch.State = patchAssigned
			patch.AssignedTo = agent.URL
			patch.Attempts++

			agentEnv := *env
			// The tracer iterates i in [Patch[0], Patch[1]) and j in
			// [Patch[2], Patch[3]); each traced (i, j) comes back as image
			// pixel (I=j=column, J=height-1-i=row). A column strip therefore
			// keeps the full i span [0, height) and bounds only j to the
			// assigned columns [X0, X1). This preserves the pre-existing
			// [x0,y0,x1,y1] patch semantics end to end.
			agentEnv.Image.Patch = [4]int{0, height, patch.X0, patch.X1}

			request := messages.RenderRequestMessage{
				Type:        messages.RenderRequest,
				Data:        agentEnv,
				OperationId: patch.OperationId,
			}
			if err := agent.writeJSON(request); err != nil {
				log.Printf("Failed to dispatch patch %v to agent '%s': %s",
					[4]int{patch.X0, patch.Y0, patch.X1, patch.Y1}, agent.URL, err)
				patch.State = patchPending
				patch.AssignedTo = ""
				patch.OperationId = ""
				patch.Attempts--
				continue
			}
			agent.setPatch(patch)
			log.Printf("Assigned patch [x0=%d, y0=%d, x1=%d, y1=%d] to agent '%s' (operation %s, attempt %d)",
				patch.X0, patch.Y0, patch.X1, patch.Y1, agent.URL, patch.OperationId, patch.Attempts)
		}
	}

	assign()

	for fatalErr == nil {
		// Completion check: every patch fully covered.
		allDone := true
		for _, patch := range patches {
			if patch.State != patchDone {
				allDone = false
				break
			}
		}
		if allDone {
			break
		}

		event := <-events

		agent := event.agent
		if !agent.alive && event.kind != "failed" {
			// Events from an agent already declared dead are stale.
			continue
		}

		switch event.kind {
		case "response":
			patch := agent.currentPatch()
			if patch == nil || patch.OperationId != event.operationId {
				log.Printf("Ignoring unexpected response from agent '%s' for operation %s",
					agent.URL, event.operationId)
				continue
			}
			if event.code == messages.RenderRequestAccepted {
				log.Printf("Agent '%s' accepted operation %s", agent.URL, event.operationId)
				continue
			}
			// The agent refused the render. Put the patch back in the pool and
			// drop this connection: a correctly idle agent accepts work.
			log.Printf("Agent '%s' rejected operation %s with code %s; requeuing patch",
				agent.URL, event.operationId, event.code)
			patch.State = patchPending
			patch.AssignedTo = ""
			patch.OperationId = ""
			agent.setPatch(nil)
			agent.alive = false
			_ = agent.Conn.Close()
			assign()

		case "pixel":
			patch := agent.currentPatch()
			if patch == nil {
				log.Printf("Ignoring pixel from idle agent '%s'", agent.URL)
				continue
			}
			if event.operationId != patch.OperationId {
				// Pixel from an operation we have already abandoned.
				continue
			}

			// The tracer returns Pixel{I: j (image column), J: height-1-i
			// (image row)}.
			x, y := event.pixel.I, event.pixel.J
			if x < 0 || x >= width || y < 0 || y >= height || !patch.contains(x, y) {
				log.Printf("Agent '%s' sent pixel (%d, %d) outside its patch [x0=%d, y0=%d, x1=%d, y1=%d]; dropping",
					agent.URL, x, y, patch.X0, patch.Y0, patch.X1, patch.Y1)
				continue
			}
			idx := y*width + x
			if covered[idx] {
				// A reassigned render re-sends pixels the dead agent had
				// already streamed. The first valid write wins; no two live
				// agents can ever hold the same patch concurrently, so this
				// is a benign re-render, never a concurrent conflict.
				skippedWrites++
				continue
			}
			covered[idx] = true
			coveredCount++
			pngImage.Set(x, y, color.RGBA{
				R: event.pixel.Color[0],
				G: event.pixel.Color[1],
				B: event.pixel.Color[2],
				A: 255,
			})
			// Count only newly covered pixels so the bar tracks real
			// progress even when a reassigned render re-sends old pixels.
			progressBar.Set(coveredCount)

		case "completed":
			patch := agent.currentPatch()
			if patch == nil || patch.OperationId != event.operationId {
				log.Printf("Ignoring completion from agent '%s' for unknown operation %s",
					agent.URL, event.operationId)
				continue
			}
			expected := patch.PixelCount()
			received := 0
			for x := patch.X0; x < patch.X1; x++ {
				for y := patch.Y0; y < patch.Y1; y++ {
					if covered[y*width+x] {
						received++
					}
				}
			}
			if received != expected {
				// The agent claims to be done but pixels are missing. Keep the
				// patch pending so the missing area gets re-rendered; pixels
				// already received stay valid and are not overwritten.
				log.Printf("Agent '%s' completed operation %s but only %d/%d pixels were received; requeuing patch",
					agent.URL, event.operationId, received, expected)
				patch.State = patchPending
			} else {
				patch.State = patchDone
				log.Printf("Patch [x0=%d, y0=%d, x1=%d, y1=%d] completed by agent '%s'",
					patch.X0, patch.Y0, patch.X1, patch.Y1, agent.URL)
			}
			patch.AssignedTo = ""
			patch.OperationId = ""
			agent.setPatch(nil)
			assign()

		case "failed":
			if !agent.alive {
				continue
			}
			agent.alive = false
			_ = agent.Conn.Close()
			log.Printf("Agent '%s' failed: %s", agent.URL, event.err)

			patch := agent.currentPatch()
			agent.setPatch(nil)
			if patch != nil && patch.State == patchAssigned {
				log.Printf("Requeuing patch [x0=%d, y0=%d, x1=%d, y1=%d] lost with agent '%s'",
					patch.X0, patch.Y0, patch.X1, patch.Y1, agent.URL)
				patch.State = patchPending
				patch.AssignedTo = ""
				patch.OperationId = ""
			}
			assign()
		}

		// If uncovered pixels remain but no live agent can work on them, fail
		// loudly rather than waiting forever or writing a partial PNG.
		liveAgents := 0
		for _, a := range agents {
			if a.alive {
				liveAgents++
			}
		}
		workRemaining := false
		for _, patch := range patches {
			if patch.State != patchDone {
				workRemaining = true
				break
			}
		}
		if workRemaining && liveAgents == 0 {
			fatalErr = fmt.Errorf(
				"all agents have failed while %d of %d pixels remain unrendered; aborting without writing a partial image",
				totalPixels-coveredCount, totalPixels)
		}
	}

	close(done)
	progressBar.Finish()
	for _, a := range agents {
		_ = a.Conn.Close()
	}
	pumpWg.Wait()

	if fatalErr != nil {
		return fatalErr
	}

	if coveredCount != totalPixels {
		return fmt.Errorf("internal error: only %d of %d pixels covered; refusing to write a partial image",
			coveredCount, totalPixels)
	}

	pngFile := utils.CreateNestedFile(env.Image.OutputFile)
	defer pngFile.Close()
	if err := png.Encode(pngFile, pngImage); err != nil {
		return fmt.Errorf("failed to encode PNG: %w", err)
	}
	if skippedWrites > 0 {
		log.Printf("Render complete: %s (%d pixels; %d re-rendered pixels were discarded because an earlier attempt already wrote them)",
			env.Image.OutputFile, totalPixels, skippedWrites)
	} else {
		log.Printf("Render complete: %s (%d pixels, every pixel written exactly once)",
			env.Image.OutputFile, totalPixels)
	}
	return nil
}

func main() {
	flag.Parse()

	specBytes, err := ioutil.ReadFile(renderSpecFile)
	if err != nil {
		log.Fatalf("Render spec file error: %v", err)
	}
	agentsBytes, err := ioutil.ReadFile(agentsFile)
	if err != nil {
		log.Fatalf("Agents list file error: %v", err)
	}

	var agentURLs []string
	if err := json.Unmarshal(agentsBytes, &agentURLs); err != nil {
		log.Fatalf("Invalid agents list: %v", err)
	}

	var env models.Specification
	if err := json.Unmarshal(specBytes, &env); err != nil {
		log.Fatalf("Invalid render spec: %v", err)
	}

	if err := run(&env, agentURLs); err != nil {
		// Never leave a partial output behind: remove a stale file if present.
		if _, statErr := os.Stat(env.Image.OutputFile); statErr == nil {
			if removeErr := os.Remove(env.Image.OutputFile); removeErr != nil {
				log.Printf("Could not remove stale output %s: %s", env.Image.OutputFile, removeErr)
			}
		}
		log.Fatalf("Render failed: %s", err)
	}
}
