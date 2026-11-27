package cmd

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alfg/ffmpegd/ffmpeg"
	"github.com/gorilla/websocket"
)

const (
	progressInterval = time.Second * 1
	writeTimeout     = time.Second * 10
	maxQueuedJobs    = 100
)

// daemon owns every job, connection and the single encode worker. All job
// addressing goes through it, so no message is ever broadcast: a status is
// delivered to the client that owns the job and nobody else.
type daemon struct {
	reg   *registry
	store *store
	queue *queue

	// nextJob hands out monotonically increasing, zero-padded job IDs.
	nextJob atomic.Uint64
	// nextClient generates IDs for clients that do not send a stable one.
	nextClient atomic.Uint64

	// newRunner builds the process wrapper for each job. Overridden in tests.
	newRunner func() encodeRunner

	// How often running jobs push progress. Overridden in tests.
	progressInterval time.Duration

	upgrader websocket.Upgrader
}

func newDaemon() *daemon {
	d := &daemon{
		reg:              newRegistry(),
		store:            newStore(),
		queue:            newQueue(maxQueuedJobs),
		progressInterval: progressInterval,
	}
	d.newRunner = func() encodeRunner { return newFFmpegRunner() }
	d.upgrader = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool {
			return isAllowedOrigin(r.Header.Get("Origin"))
		},
	}
	return d
}

// start runs the encode worker: jobs are processed one at a time so a queued
// job never contends for the encoder.
func (d *daemon) start() {
	go d.worker()
}

func (d *daemon) worker() {
	for {
		j, ok := d.queue.pop()
		if !ok {
			return
		}
		// A cancel or disconnect while queued already removed and terminated
		// most jobs; guard against one that terminated after removal.
		if j.isTerminal() {
			continue
		}
		d.runJob(j)
	}
}

// handleWS is the /ws handler for one connection.
func (d *daemon) handleWS(w http.ResponseWriter, r *http.Request) {
	if origin := r.Header.Get("Origin"); !isAllowedOrigin(origin) {
		fmt.Printf("\rRejected connection from %q: not an allowed origin.%s\n", origin, clearLine)
		http.Error(w, "origin not allowed", http.StatusForbidden)
		return
	}
	ws, err := d.upgrader.Upgrade(w, r, nil)
	if err != nil {
		fmt.Printf("\rWaiting for connection...%s websocket connection failed!%s\n", "\x1b[31m", clearLine)
		return
	}

	// The client is unknown until the first message names (or is assigned) an
	// ID. Reconnecting with the same clientID rebinds the live connection and
	// every job the client owns. c is reassigned once that identity exists, so
	// the cleanup closure reads it at exit rather than capturing it now.
	c := &client{id: "", conn: ws}
	defer func() { d.onDisconnect(c, ws) }()

	fmt.Printf("\rWaiting for connection......%sconnected!%s", "\x1b[32m", clearLine)
	for {
		_, data, err := ws.ReadMessage()
		if err != nil {
			fmt.Printf("\rWaiting for connection...%sdisconnected!%s", "\x1b[31m", clearLine)
			return
		}

		var msg Message
		if err := json.Unmarshal(data, &msg); err != nil {
			d.sendTo(c, Status{Err: "invalid message: " + err.Error()})
			continue
		}

		// First message establishes (or reclaims) the client identity.
		if c.id == "" {
			clientID := msg.ClientID
			if clientID == "" {
				clientID = "ephemeral-" + strconv.FormatUint(d.nextClient.Add(1), 10)
			}
			c = d.reg.connect(clientID, ws)
		}

		switch msg.Type {
		case "encode":
			d.handleEncode(c, msg)
		case "cancel":
			d.handleCancel(c, msg)
		case "query":
			d.handleQuery(c, msg)
		default:
			d.sendTo(c, Status{Err: fmt.Sprintf("unknown message type %q", msg.Type)})
		}
	}
}

// handleEncode registers and queues a job for the sending client.
func (d *daemon) handleEncode(c *client, msg Message) {
	id := msg.ID
	seq := d.nextJob.Add(1)
	if id == "" {
		id = "job-" + strconv.FormatUint(seq, 10)
	}
	j := &job{
		id:       id,
		seq:      seq,
		clientID: c.id,
		msg:      msg,
		phase:    phaseQueued,
	}
	if !d.store.put(j) {
		d.sendTo(c, Status{ID: id, Err: "a job with that id already exists"})
		return
	}

	if !d.queue.tryAdd(j) {
		// Queue full: reject only this new job. It never reaches the worker and
		// cannot affect anything already queued or running. Record the terminal
		// rejection so a later query gives a definite answer.
		s := Status{ID: id, State: stateFailed, Err: "too many encodes queued, try again later"}
		j.finish(s)
		d.store.markFinished(id)
		d.sendTo(c, s)
		return
	}
	d.sendTo(c, Status{ID: id, State: stateQueued})
}

// handleCancel stops a job, but only one the sending client owns. A cancel
// without an ID applies to the client's latest active job, preserving the
// original single-client "cancel" behaviour.
func (d *daemon) handleCancel(c *client, msg Message) {
	j := d.resolveJob(c, msg.ID)
	if j == nil {
		d.sendTo(c, Status{ID: msg.ID, State: stateNotFound, Err: "no active job to cancel"})
		return
	}
	if j.clientID != c.id {
		d.sendTo(c, Status{ID: j.id, State: stateNotFound, Err: "no active job to cancel"})
		return
	}
	d.cancelJob(j)
}

// resolveJob finds a job by ID, or the client's latest active job when id is
// empty.
func (d *daemon) resolveJob(c *client, id string) *job {
	if id != "" {
		j, ok := d.store.get(id)
		if !ok {
			return nil
		}
		return j
	}
	j, ok := d.store.latestActive(c.id)
	if !ok {
		return nil
	}
	return j
}

// cancelJob drives an owned job to its cancelled terminal state from any
// phase: queued, probing or encoding.
func (d *daemon) cancelJob(j *job) {
	wasQueued := j.requestCancel()

	if wasQueued {
		// Still waiting in the queue: remove it and produce the terminal state
		// immediately, so cancel is observable even though ffmpeg never ran.
		if d.queue.remove(j.id) {
			d.terminate(j, Status{ID: j.id, State: stateCancelled, Cancelled: true})
			return
		}
		// The worker popped it between the phase check and the removal. It is
		// now responsible for honouring j.cancel and emitting the terminal
		// status; nothing more to do here.
		return
	}

	// Probing or encoding: the runner is stopped and runJob emits the terminal
	// status. A job already terminal simply ignores the duplicate cancel.
}

// handleQuery answers reconnecting clients. With an ID it returns that job's
// current or final status; without one it lists every job the client owns.
func (d *daemon) handleQuery(c *client, msg Message) {
	if msg.ID != "" {
		j, ok := d.store.get(msg.ID)
		if !ok || j.clientID != c.id {
			// Definite answer for a job that was cleaned up or never existed.
			d.sendTo(c, Status{ID: msg.ID, State: stateNotFound})
			return
		}
		d.sendTo(c, j.snapshot())
		return
	}

	jobs := d.store.forClient(c.id)
	resp := JobsResponse{Type: "jobs", Jobs: make([]Status, 0, len(jobs))}
	for _, j := range jobs {
		resp.Jobs = append(resp.Jobs, j.snapshot())
	}
	d.sendTo(c, resp)
}

// onDisconnect is the connection cleanup. Queued jobs are removed, running or
// probing jobs are stopped, so the encoder and temp files are released. A
// handler whose connection was already replaced by a reconnect does nothing:
// the live connection still owns the jobs.
func (d *daemon) onDisconnect(c *client, conn *websocket.Conn) {
	if c.id == "" {
		return // Closed before ever sending a message; nothing was owned.
	}
	if !c.ownsConn(conn) {
		return // A reconnect rebound this client; the stale connection just exits.
	}
	for _, j := range d.store.activeForClient(c.id) {
		d.cancelJob(j)
	}
	c.disconnect()
	d.reg.remove(c)
}

// runJob is the single worker goroutine for one dequeued job.
func (d *daemon) runJob(j *job) {
	msg := j.msg
	fmt.Printf("\rEncoding %s -> %s%s\n", msg.Input, msg.Output, clearLine)

	runner := d.newRunner()
	j.mu.Lock()
	// A cancel that landed while queued but lost the queue-removal race:
	// honour it before touching any process.
	if j.cancel {
		j.mu.Unlock()
		d.terminate(j, Status{ID: j.id, State: stateCancelled, Cancelled: true})
		return
	}
	j.runner = runner
	j.phase = phaseProbing
	j.mu.Unlock()

	// A cancel can also land between the queue pop and the first phase work;
	// check before building the command so no temp output is even created.
	if j.cancelled() {
		d.terminate(j, Status{ID: j.id, State: stateCancelled, Cancelled: true})
		return
	}

	e, err := runner.NewEncode(msg.Input, msg.Output, msg.Payload)
	if err != nil {
		d.failJob(j, err)
		return
	}
	defer e.Close()

	probe, err := runner.Probe(msg.Input)
	if err != nil {
		d.finishWithError(j, err, e)
		return
	}

	j.mu.Lock()
	if j.cancel {
		j.mu.Unlock()
		d.finishWithError(j, ffmpeg.ErrCancelled, e)
		return
	}
	j.phase = phaseRunning
	j.mu.Unlock()

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		d.trackProgress(j, runner, e.OutputDuration(probe.Duration()), totalFrames(probe), done)
	}()

	err = runner.RunEncode(e)
	// Stop progress before the terminal status so none can follow it.
	close(done)
	wg.Wait()

	switch {
	case errors.Is(err, ffmpeg.ErrCancelled):
		d.finishWithError(j, ffmpeg.ErrCancelled, e)
	case err != nil:
		d.finishWithError(j, err, e)
	default:
		fmt.Printf("\rEncode finished: %s%s\n", msg.Output, clearLine)
		d.terminate(j, Status{ID: j.id, State: stateComplete, Percent: 100})
	}
	fmt.Printf("Waiting for next job...")
}

// failJob ends a job that failed before an Encode existed (bad payload).
func (d *daemon) failJob(j *job, err error) {
	fmt.Printf("\r%sEncode failed:%s %s%s\n", "\x1b[31m", "\x1b[0m", err, clearLine)
	d.terminate(j, Status{ID: j.id, State: stateFailed, Err: err.Error()})
}

// finishWithError maps a runner error onto the right terminal state and, for a
// cancellation, removes the partial output so no temp artifact is left behind.
func (d *daemon) finishWithError(j *job, err error, e *ffmpeg.Encode) {
	if errors.Is(err, ffmpeg.ErrCancelled) {
		fmt.Printf("\rEncode cancelled.%s\n", clearLine)
		if j.msg.Output != "" {
			if err := os.Remove(j.msg.Output); err != nil && !os.IsNotExist(err) {
				fmt.Printf("\rCould not remove partial output %q: %v%s\n", j.msg.Output, err, clearLine)
			}
		}
		d.terminate(j, Status{ID: j.id, State: stateCancelled, Cancelled: true})
		return
	}
	d.failJob(j, err)
}

// terminate records a job's single terminal state and delivers it exactly once
// to its owner. The result stays in the store, so a client that was offline at
// this moment retrieves it on reconnect instead of missing it.
func (d *daemon) terminate(j *job, s Status) {
	final, won := j.finish(s)
	if !won {
		return
	}
	d.store.markFinished(j.id)
	if c, ok := d.reg.get(j.clientID); ok {
		d.sendTo(c, final)
	}
}

// sendTo writes to one client, treating an offline client as a retry-later via
// the stored terminal result rather than a fatal error.
func (d *daemon) sendTo(c *client, v any) {
	if c == nil || c.id == "" {
		return
	}
	_ = c.send(v)
}

// totalFrames returns the frame count of the first video stream, or 0.
func totalFrames(p *ffmpeg.FFProbeResponse) int {
	for _, s := range p.Streams {
		if s.CodecType == "video" {
			n, _ := strconv.Atoi(s.NbFrames)
			return n
		}
	}
	return 0
}

// trackProgress reports a running job's progress to its owner only, until done
// is closed. Progress is measured against output duration when known, frame
// count otherwise. Each pass of a two-pass encode is half the total.
func (d *daemon) trackProgress(j *job, runner encodeRunner, duration float64, frames int, done <-chan struct{}) {
	ticker := time.NewTicker(d.progressInterval)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			// Never emit progress for a job that already reached a terminal
			// state; the terminal status must be the last message for the job.
			if j.isTerminal() {
				return
			}
			p := runner.Progress()
			if p.Passes == 0 {
				continue
			}

			frac := -1.0
			switch {
			case duration > 0:
				frac = float64(p.OutTimeUS) / 1e6 / duration
			case frames > 0:
				frac = float64(p.Frame) / float64(frames)
			}

			var pct float64
			if frac >= 0 {
				pct = (float64(p.Pass-1) + math.Min(frac, 1)) / float64(p.Passes) * 100
				// 100 tells the client the job is done, so hold just short of
				// it until ffmpeg exits.
				pct = math.Min(math.Round(pct*100)/100, 99.99)
			}

			pass := ""
			if p.Passes > 1 {
				pass = fmt.Sprintf(" pass %d/%d", p.Pass, p.Passes)
			}
			if frac >= 0 {
				fmt.Printf("\rEncoding...%s %0.2f%% %s @ %0.2f fps%s", pass, pct, p.Speed, p.FPS, clearLine)
			} else {
				fmt.Printf("\rEncoding...%s %0.1fs done %s @ %0.2f fps%s", pass, float64(p.OutTimeUS)/1e6, p.Speed, p.FPS, clearLine)
			}

			c, ok := d.reg.get(j.clientID)
			if !ok {
				continue // Offline: progress is skipped, terminal result is stored.
			}
			d.sendTo(c, Status{ID: j.id, State: stateRunning, Percent: pct, Speed: p.Speed, FPS: p.FPS})
		}
	}
}
