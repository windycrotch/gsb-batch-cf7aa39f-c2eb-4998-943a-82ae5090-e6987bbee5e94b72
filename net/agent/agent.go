package main

import (
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/DheerendraRathor/GoTracer/models"
	messages "github.com/DheerendraRathor/GoTracer/net/constants"
	"github.com/DheerendraRathor/GoTracer/tracer"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

const (
	// pingPeriod is how often the agent pings the master.
	pingPeriod = 15 * time.Second
	// pongWait is the maximum time the agent waits for a pong (or any other
	// frame) from the master before considering the connection dead.
	pongWait = 45 * time.Second
	// writeWait is the deadline for every write on the websocket.
	writeWait   = 10 * time.Second
	pingMessage = "a"
)

var addr = flag.String("addr", "", "http service address")

var upgrader = websocket.Upgrader{}

// errFrozen is returned by the write helpers once the test-only freeze is
// active, so senders stop touching the socket without closing it.
var errFrozen = errors.New("agent frozen for heartbeat test")

// busyMu guards activeConn and busy. Together they describe whether the agent
// can accept a new render: busy is true while a render is running (including
// after the websocket that started it has dropped), and activeConn is the
// currently attached master connection (at most one).
var (
	busyMu     sync.Mutex
	activeConn *websocket.Conn
	busy       bool
)

// RenderingClient handles one master websocket connection for its whole
// lifetime. A connection may carry several render operations sequentially;
// only one render runs at any time and a second, overlapping request is
// rejected instead of being started.
type RenderingClient struct {
	Conn *websocket.Conn

	WriteMu  sync.Mutex // serialises all writes on Conn
	RenderMu sync.Mutex // guards the per-connection render state below

	OperationId string
	StopChan    chan bool
	Results     chan *models.Pixel

	renderWg  sync.WaitGroup
	closeOnce sync.Once

	// frozen, when set, makes the client stop answering pings and stop
	// reading while keeping the TCP connection open. It is a test-only
	// mechanism (driven by GOTRACER_FREEZE_AFTER) for simulating an agent
	// that hangs without disconnecting, so the master must detect it via the
	// heartbeat read deadline.
	frozen int32
}

// freezeAfter returns the optional test-only hang delay.
func freezeAfter() time.Duration {
	raw := os.Getenv("GOTRACER_FREEZE_AFTER")
	if raw == "" {
		return 0
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0
	}
	return d
}

// markFrozen flips the client into the frozen state: the TCP connection stays
// open but no further frames are read, answered or written. It reports whether
// the state actually changed.
func (c *RenderingClient) markFrozen() bool {
	return atomic.SwapInt32(&c.frozen, 1) == 0
}

// freeze marks the client frozen and then parks the calling goroutine for the
// lifetime of the process, mimicking an unresponsive but still-connected agent.
func (c *RenderingClient) freeze() {
	if !c.markFrozen() {
		select {} // already frozen
	}
	log.Println("Agent is freezing (heartbeat test): connection stays open but no frames are handled")
	select {}
}

func (c *RenderingClient) writeJSON(v interface{}) error {
	// A frozen agent must not emit any frame while its TCP connection stays
	// open, so the master can only notice it via the heartbeat timeout.
	if atomic.LoadInt32(&c.frozen) != 0 {
		return errFrozen
	}
	c.WriteMu.Lock()
	defer c.WriteMu.Unlock()
	_ = c.Conn.SetWriteDeadline(time.Now().Add(writeWait))
	return c.Conn.WriteJSON(v)
}

func (c *RenderingClient) writeControl(messageType int, data []byte) error {
	if atomic.LoadInt32(&c.frozen) != 0 {
		return errFrozen
	}
	c.WriteMu.Lock()
	defer c.WriteMu.Unlock()
	return c.Conn.WriteControl(messageType, data, time.Now().Add(writeWait))
}

// runRender owns one render operation end to end. It runs the tracer, closes
// the results channel when the tracer stops and, when the render is over,
// returns the agent to the idle state.
func (c *RenderingClient) runRender(data models.Specification, operationId string, stopChan chan bool, results chan *models.Pixel) {
	defer c.renderWg.Done()
	defer close(results)

	tracer.GoTrace(&data, true, results, true, stopChan)

	c.RenderMu.Lock()
	if c.OperationId == operationId {
		c.OperationId = ""
		c.StopChan = nil
	}
	c.RenderMu.Unlock()

	busyMu.Lock()
	busy = false
	busyMu.Unlock()
}

// shutdown is called once when the connection ends. It cancels any in-flight
// render and drains the pixels the abandoned render still emits so the tracer
// cannot block. When the tracer goroutines have all exited the agent is idle
// again and can accept a fresh connection.
func (c *RenderingClient) shutdown() {
	c.closeOnce.Do(func() {
		c.RenderMu.Lock()
		stop := c.StopChan
		results := c.Results
		c.RenderMu.Unlock()

		if stop != nil {
			close(stop)
		}
		_ = c.Conn.Close()

		if results != nil {
			// runRender closes results once the tracer stops; this range
			// returns then and discards any leftover pixels.
			for range results {
			}
		}
		c.renderWg.Wait()
		log.Println("Connection shut down; agent is available again")
	})
}

func (c *RenderingClient) pingThread() {
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()
	for range ticker.C {
		if err := c.writeControl(websocket.PingMessage, []byte(pingMessage)); err != nil {
			return
		}
	}
}

// readLoop parses incoming render requests. It never starts a second render
// while one is in progress: the duplicate request gets an explicit rejection
// response carrying both its own operation id and the id of the render that is
// blocking it.
func (c *RenderingClient) readLoop() {
	defer c.shutdown()

	_ = c.Conn.SetReadDeadline(time.Now().Add(pongWait))
	c.Conn.SetPongHandler(func(string) error {
		_ = c.Conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})
	// Default behaviour answers pings automatically. When a freeze is armed for
	// testing, a frozen client swallows pings instead of replying so the master
	// observes silence on a still-open TCP connection.
	c.Conn.SetPingHandler(func(string) error {
		if atomic.LoadInt32(&c.frozen) != 0 {
			return nil
		}
		return c.writeControl(websocket.PongMessage, []byte(pingMessage))
	})

	if d := freezeAfter(); d > 0 {
		go func() {
			time.Sleep(d)
			c.freeze()
		}()
	}

	var message messages.WebSocketMessage
	for {
		_, rawMsg, err := c.Conn.ReadMessage()
		if err != nil {
			log.Printf("Connection read ended: %s", err)
			return
		}

		if err := json.Unmarshal(rawMsg, &message); err != nil {
			log.Printf("Unable to understand message: %s", err)
			continue
		}

		if message.Type != messages.RenderRequest {
			continue
		}

		var renderReq messages.RenderRequestMessage
		if err := json.Unmarshal(rawMsg, &renderReq); err != nil {
			log.Printf("Unable to parse render request: %s", err)
			continue
		}

		operationId := strings.TrimSpace(renderReq.OperationId)
		if operationId == "" {
			byteOpId, _ := uuid.NewRandom()
			operationId = byteOpId.String()
		}

		c.RenderMu.Lock()
		if c.OperationId != "" {
			// A render is already running on this connection. Refuse the
			// duplicate without touching the running render.
			currentOperationId := c.OperationId
			c.RenderMu.Unlock()
			response := messages.RenderRequestResponseMessage{
				Type:               messages.RenderRequestResponse,
				Code:               messages.RenderRequestTracingAlreadyInProgress,
				OperationId:        operationId,
				CurrentOperationId: currentOperationId,
			}
			if err := c.writeJSON(response); err != nil {
				log.Printf("Unable to send rejection response: %s", err)
				return
			}
			log.Printf("Rejected render request %s: render %s is in progress",
				operationId, currentOperationId)
			continue
		}

		c.OperationId = operationId
		c.StopChan = make(chan bool)
		stopChan := c.StopChan
		c.Results = make(chan *models.Pixel, 100)
		results := c.Results
		c.renderWg.Add(1)
		c.RenderMu.Unlock()

		busyMu.Lock()
		busy = true
		busyMu.Unlock()

		go c.runRender(renderReq.Data, operationId, stopChan, results)
		go c.resultSender(operationId, results)

		response := messages.RenderRequestResponseMessage{
			Type:        messages.RenderRequestResponse,
			Code:        messages.RenderRequestAccepted,
			OperationId: operationId,
		}
		if err := c.writeJSON(response); err != nil {
			log.Printf("Unable to send acceptance response: %s", err)
			return
		}
	}
}

// resultSender forwards pixels of one render and ends on its nil sentinel.
// After completion the client is back to idle so the next request on the same
// connection is accepted.
func (c *RenderingClient) resultSender(operationId string, results <-chan *models.Pixel) {
	handleErr := func(err error) bool {
		if errors.Is(err, errFrozen) {
			// The connection stays open but no further frames go out, so the
			// master can only notice this agent via its heartbeat watchdog.
			// Stop the sender; shutdown (on read-loop exit) drains the rest of
			// the in-flight render so tracer goroutines cannot block forever.
			log.Printf("Agent frozen; suspending sends for operation %s", operationId)
			return false
		}
		log.Printf("Unable to send message for operation %s: %s", operationId, err)
		c.shutdown()
		return false
	}

	for pixel := range results {
		if pixel == nil {
			break
		}
		message := messages.PixelResultMessage{
			Type:        messages.PixelResult,
			Data:        *pixel,
			OperationId: operationId,
		}
		if err := c.writeJSON(message); err != nil {
			if !handleErr(err) {
				return
			}
		}
	}

	completed := messages.WebSocketMessage{
		Type:        messages.RenderingCompleted,
		OperationId: operationId,
	}
	if err := c.writeJSON(completed); err != nil {
		if !handleErr(err) {
			return
		}
	}

	log.Printf("Render %s completed; agent is available again", operationId)
}

func agentHandler(w http.ResponseWriter, r *http.Request) {
	log.Println("Received a connection request")

	busyMu.Lock()
	if activeConn != nil || busy {
		busyMu.Unlock()
		log.Print("Agent is busy; rejecting new connection")
		http.Error(w, "An active connection or render already exists", http.StatusConflict)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		busyMu.Unlock()
		log.Print("upgrade:", err)
		return
	}
	activeConn = conn
	busyMu.Unlock()

	defer func() {
		busyMu.Lock()
		if activeConn == conn {
			activeConn = nil
		}
		busyMu.Unlock()
		_ = conn.Close()
	}()

	client := &RenderingClient{
		Conn: conn,
	}
	go client.pingThread()
	client.readLoop()
}

func agentStatusHandler(w http.ResponseWriter, r *http.Request) {
	busyMu.Lock()
	status := messages.AgentStatus{
		Available: activeConn == nil && !busy,
		Cores:     runtime.NumCPU(),
	}
	busyMu.Unlock()

	jsonStatus, err := json.Marshal(status)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(jsonStatus)
}

func main() {
	flag.Parse()

	if *addr == "" {
		flag.Usage()
		log.Fatalf("Agent address \"%s\" is invalid.", *addr)
	}

	log.SetFlags(0)
	http.HandleFunc("/", agentHandler)
	http.HandleFunc("/status", agentStatusHandler)
	log.Fatal(http.ListenAndServe(*addr, nil))
}
