package cmd

import (
	"errors"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var errClientOffline = errors.New("client is not connected")

// client is one browser session, identified by a stable clientID. A browser
// that reconnects with the same clientID becomes the same client: its live
// connection is replaced, and ownership of its earlier jobs follows it.
//
// gorilla/websocket allows one concurrent writer per connection, so every
// write goes through writeMu. The connection itself may be swapped on rebind.
type client struct {
	id string

	mu     sync.Mutex
	conn   *websocket.Conn
	closed bool
}

// rebind hands the client over to a new connection, closing the old one.
func (c *client) rebind(conn *websocket.Conn) {
	c.mu.Lock()
	old := c.conn
	c.conn = conn
	c.closed = false
	c.mu.Unlock()

	if old != nil && old != conn {
		old.Close()
	}
}

// disconnect marks the client offline and closes its connection.
func (c *client) disconnect() {
	c.mu.Lock()
	c.closed = true
	conn := c.conn
	c.mu.Unlock()
	if conn != nil {
		conn.Close()
	}
}

// ownsConn reports whether conn is the connection currently bound to the
// client. A reconnect rebinds a newer connection, so a stale handler whose
// connection was replaced must not run disconnect cleanup.
func (c *client) ownsConn(conn *websocket.Conn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn == conn
}

// send writes one JSON message to the client's current connection. It fails
// (rather than blocking forever) when the client is offline or the write
// errors; callers treat a failure as "client will get this from a reconnect
// query", since terminal results are also stored on the job.
func (c *client) send(v any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.conn == nil {
		return errClientOffline
	}
	c.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	if err := c.conn.WriteJSON(v); err != nil {
		c.closed = true
		return err
	}
	return nil
}

// registry tracks connected clients by their stable clientID.
type registry struct {
	mu      sync.Mutex
	clients map[string]*client
}

func newRegistry() *registry {
	return &registry{clients: make(map[string]*client)}
}

// connect returns the client for clientID, binding conn to it. A new client is
// created on first contact; a returning client takes over from any stale
// connection it still holds.
func (r *registry) connect(clientID string, conn *websocket.Conn) *client {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.clients[clientID]
	if !ok {
		c = &client{id: clientID, conn: conn}
		r.clients[clientID] = c
		return c
	}
	c.rebind(conn)
	return c
}

// get returns the client, if still registered.
func (r *registry) get(clientID string) (*client, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.clients[clientID]
	return c, ok
}

// remove deletes a client once it has no live connection. A rebind that raced
// the disconnect leaves the replacement client in place.
func (r *registry) remove(c *client) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur, ok := r.clients[c.id]
	if !ok || cur != c {
		return
	}
	cur.mu.Lock()
	offline := cur.closed
	cur.mu.Unlock()
	if offline {
		delete(r.clients, c.id)
	}
}
