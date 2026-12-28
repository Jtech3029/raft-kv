// Package transport carries RPCs between servers, and from clients to
// servers, over TCP using net/rpc.
package transport

import (
	"log"
	"net"
	"net/rpc"
	"sync"
	"time"
)

// Client is a connection to one server. It connects on first use and
// reconnects after a failure, so it can be created before the server is up
// and keeps working across server restarts. Safe for concurrent use.
type Client struct {
	addr    string
	timeout time.Duration

	mu      sync.Mutex
	rc      *rpc.Client // nil when not connected
	dialing bool
	closed  bool
}

// NewClient returns a client for the server at addr. timeout bounds both
// connecting and each call.
func NewClient(addr string, timeout time.Duration) *Client {
	return &Client{addr: addr, timeout: timeout}
}

// Call sends an RPC and waits for the reply. It returns false if the
// server could not be reached, did not answer within the timeout, or
// returned an error; the caller cannot tell whether the request ran.
func (c *Client) Call(method string, args interface{}, reply interface{}) bool {
	rc := c.conn()
	if rc == nil {
		return false
	}
	call := rc.Go(method, args, reply, make(chan *rpc.Call, 1))
	timer := time.NewTimer(c.timeout)
	defer timer.Stop()
	select {
	case <-call.Done:
		if call.Error == nil {
			return true
		}
		if _, fromHandler := call.Error.(rpc.ServerError); !fromHandler {
			c.drop(rc) // the connection itself failed
		}
		return false
	case <-timer.C:
		// The connection may be dead without TCP having noticed yet.
		// Start over with a new one next time.
		c.drop(rc)
		return false
	}
}

// Close closes the connection. Later calls fail.
func (c *Client) Close() {
	c.mu.Lock()
	rc := c.rc
	c.rc = nil
	c.closed = true
	c.mu.Unlock()
	if rc != nil {
		rc.Close()
	}
}

// conn returns the current connection, dialing if there is none. While
// one caller is dialing, the others fail right away instead of queueing
// up behind an unreachable server.
func (c *Client) conn() *rpc.Client {
	c.mu.Lock()
	if c.rc != nil || c.closed || c.dialing {
		rc := c.rc
		c.mu.Unlock()
		return rc
	}
	c.dialing = true
	c.mu.Unlock()

	nc, err := net.DialTimeout("tcp", c.addr, c.timeout)

	c.mu.Lock()
	defer c.mu.Unlock()
	c.dialing = false
	if err != nil {
		return nil
	}
	if c.closed {
		nc.Close()
		return nil
	}
	c.rc = rpc.NewClient(nc)
	return c.rc
}

func (c *Client) drop(rc *rpc.Client) {
	c.mu.Lock()
	if c.rc == rc {
		c.rc = nil
	}
	c.mu.Unlock()
	rc.Close()
}

// Server accepts connections on a listener and serves RPCs on them.
type Server struct {
	ln  net.Listener
	rpc *rpc.Server

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
}

func NewServer(ln net.Listener) *Server {
	return &Server{ln: ln, rpc: rpc.NewServer(), conns: make(map[net.Conn]struct{})}
}

// Register makes rcvr's methods callable as "name.Method".
func (s *Server) Register(name string, rcvr interface{}) error {
	return s.rpc.RegisterName(name, rcvr)
}

// Addr is the address the server is listening on.
func (s *Server) Addr() net.Addr { return s.ln.Addr() }

// Serve accepts connections until Close is called.
func (s *Server) Serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return
			}
			log.Printf("transport: accept: %v", err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			conn.Close()
			return
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		go func() {
			s.rpc.ServeConn(conn) // returns when the connection closes
			s.mu.Lock()
			delete(s.conns, conn)
			s.mu.Unlock()
		}()
	}
}

// Close stops listening and closes every open connection.
func (s *Server) Close() {
	s.mu.Lock()
	s.closed = true
	conns := make([]net.Conn, 0, len(s.conns))
	for conn := range s.conns {
		conns = append(conns, conn)
	}
	s.mu.Unlock()

	s.ln.Close()
	for _, conn := range conns {
		conn.Close()
	}
}
