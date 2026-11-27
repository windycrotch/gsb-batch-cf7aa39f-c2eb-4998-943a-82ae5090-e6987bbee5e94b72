// duplicate-client opens one websocket connection to an agent, sends two
// render requests back-to-back while the first render is still running, and
// verifies that:
//
//  1. the first request is accepted,
//  2. the second request is rejected with the rejection code and both the
//     duplicate operation id and the running operation id,
//  3. exactly one render runs (one RenderingCompleted message arrives),
//  4. after completion a third request is accepted again.
//
// Exit code is non-zero on any mismatch.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io/ioutil"
	"os"
	"time"

	messages "github.com/DheerendraRathor/GoTracer/net/constants"
	"github.com/gorilla/websocket"
)

type rawMessage struct {
	Type        string          `json:"Type"`
	Code        string          `json:"Code"`
	OperationId string          `json:"OperationId"`
	CurrentOp   string          `json:"CurrentOperationId"`
	Data        json.RawMessage `json:"Data"`
}

func must(cond bool, format string, args ...interface{}) {
	if !cond {
		fmt.Fprintf(os.Stderr, "FAIL: "+format+"\n", args...)
		os.Exit(1)
	}
}

func main() {
	agentAddr := flag.String("agent", "localhost:9190", "agent host:port")
	specFile := flag.String("spec", "", "render spec JSON file")
	flag.Parse()

	specBytes, err := ioutil.ReadFile(*specFile)
	must(err == nil, "cannot read spec: %s", err)

	url := fmt.Sprintf("ws://%s/", *agentAddr)
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	conn, _, err := dialer.Dial(url, nil)
	must(err == nil, "dial failed: %s", err)
	defer conn.Close()

	send := func(opID string) {
		req := map[string]interface{}{
			"Type":        messages.RenderRequest,
			"OperationId": opID,
			"Data":        json.RawMessage(specBytes),
		}
		err := conn.WriteJSON(req)
		must(err == nil, "write request failed: %s", err)
	}

	read := func() rawMessage {
		must(conn.SetReadDeadline(time.Now().Add(60*time.Second)) == nil, "deadline")
		_, raw, err := conn.ReadMessage()
		must(err == nil, "read failed: %s", err)
		var msg rawMessage
		must(json.Unmarshal(raw, &msg) == nil, "bad json: %s", string(raw))
		return msg
	}

	// 1. first request -> accepted
	send("op-first")
	resp1 := read()
	must(resp1.Type == messages.RenderRequestResponse, "expected first response, got %s", resp1.Type)
	must(resp1.Code == string(messages.RenderRequestAccepted),
		"first request should be accepted, got code %s", resp1.Code)
	must(resp1.OperationId == "op-first", "accepted response must carry the request operation id")
	fmt.Println("first request accepted as op-first")

	// 2. second request while rendering -> rejected with both operation ids
	send("op-second")
	resp2 := read()
	must(resp2.Type == messages.RenderRequestResponse, "expected second response, got %s", resp2.Type)
	must(resp2.Code == string(messages.RenderRequestTracingAlreadyInProgress),
		"second request should be rejected with %s, got %s",
		messages.RenderRequestTracingAlreadyInProgress, resp2.Code)
	must(resp2.OperationId == "op-second",
		"rejection must carry the rejected request's operation id, got %q", resp2.OperationId)
	must(resp2.CurrentOp == "op-first",
		"rejection must identify the running operation, got %q", resp2.CurrentOp)
	fmt.Println("second request rejected; running operation op-first identified")

	// 3. drain pixel messages until the single render completes
	completed := 0
	for {
		msg := read()
		if msg.Type == messages.RenderingCompleted {
			completed++
			must(msg.OperationId == "op-first",
				"completion must reference op-first, got %q", msg.OperationId)
			break
		}
		must(msg.Type == messages.PixelResult, "unexpected message type %s", msg.Type)
	}
	must(completed == 1, "expected exactly one render to complete, got %d", completed)
	fmt.Println("exactly one render ran and completed")

	// Give the agent a moment to return to idle, then ask for more work.
	time.Sleep(500 * time.Millisecond)

	// 4. third request after completion -> accepted again
	send("op-third")
	resp3 := read()
	must(resp3.Type == messages.RenderRequestResponse, "expected third response, got %s", resp3.Type)
	must(resp3.Code == string(messages.RenderRequestAccepted),
		"post-completion request should be accepted, got %s", resp3.Code)
	must(resp3.OperationId == "op-third", "third acceptance must carry op-third")
	fmt.Println("third request accepted after the render ended")

	// Close without draining; the agent must tolerate this and reset to idle.
	fmt.Println("PASS: duplicate request rejected, single render, re-acceptance works")
}
