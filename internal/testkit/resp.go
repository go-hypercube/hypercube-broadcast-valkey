// Package testkit provides owned RESP fixtures for protocol fault injection.
package testkit

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// Conn wraps one fixture connection and its cooperative lifetime.
type Conn struct {
	SubscriptionCount int // SubscriptionCount is private per fixture handler goroutine.
	// Conn is closed at fixture shutdown to unblock socket work.
	net.Conn
	// Context is canceled when fixture teardown starts.
	Context context.Context
}

// Server owns its listener, accepted connections, and all handler goroutines.
type Server struct {
	// Addr is the loopback fixture endpoint.
	Addr string
	// listener admits controlled fixture connections.
	listener net.Listener
	// cancel interrupts cooperative custom handlers.
	cancel context.CancelFunc
	// mu protects accepted connections during concurrent teardown.
	mu sync.Mutex
	// conns tracks sockets until handlers exit.
	conns map[net.Conn]bool
	// workers joins accept and connection owners.
	workers sync.WaitGroup
}

// Start registers teardown and serves RESP commands. handle returns false to
// close a connection, or true after writing a controlled response. nil delegates
// ordinary commands to DefaultReply. Handlers must honor Conn.Context.
func Start(t *testing.T, handle func(*Conn, []string) bool) *Server {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return startListener(t, listener, handle)
}

// StartTLS runs the same owned RESP fixture through a real TLS server.
func StartTLS(t *testing.T, config *tls.Config, handle func(*Conn, []string) bool) *Server {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return startListener(t, tls.NewListener(listener, config), handle)
}

// startListener owns the plaintext or TLS accept loop and its handlers.
func startListener(t *testing.T, listener net.Listener, handle func(*Conn, []string) bool) *Server {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{Addr: listener.Addr().String(), listener: listener, cancel: cancel, conns: make(map[net.Conn]bool)}
	s.workers.Go(func() {
		for {
			raw, err := listener.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			if ctx.Err() != nil {
				s.mu.Unlock()
				_ = raw.Close()
				return
			}
			s.conns[raw] = true
			s.mu.Unlock()
			s.workers.Go(func() {
				defer func() { _ = raw.Close(); s.mu.Lock(); delete(s.conns, raw); s.mu.Unlock() }()
				c := &Conn{Conn: raw, Context: ctx}
				r := bufio.NewReader(raw)
				for {
					args, err := ReadCommand(r)
					if err != nil {
						return
					}
					if handle == nil {
						if !DefaultReply(c, args) {
							return
						}
					} else if !handle(c, args) {
						return
					}
				}
			})
		}
	})
	t.Cleanup(s.Close)
	return s
}

// Close interrupts and joins fixture handlers before returning.
func (s *Server) Close() {
	s.cancel()
	_ = s.listener.Close()
	s.mu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.workers.Wait()
}

// ReadCommand reads bounded command arrays; fixture inputs are SDK-generated.
func ReadCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if !strings.HasPrefix(line, "*") {
		return nil, io.ErrUnexpectedEOF
	}
	n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil || n < 1 || n > 1024 {
		return nil, io.ErrUnexpectedEOF
	}
	args := make([]string, n)
	for i := range n {
		line, err = r.ReadString('\n')
		if err != nil || !strings.HasPrefix(line, "$") {
			return nil, io.ErrUnexpectedEOF
		}
		size, err := strconv.Atoi(strings.TrimSpace(line[1:]))
		if err != nil || size < 0 || size > 1<<20 {
			return nil, io.ErrUnexpectedEOF
		}
		raw := make([]byte, size+2)
		if _, err = io.ReadFull(r, raw); err != nil {
			return nil, err
		}
		args[i] = string(raw[:size])
	}
	return args, nil
}

// DefaultReply handles handshake and PING without external Redis state.
func DefaultReply(c *Conn, args []string) bool {
	var reply string
	switch strings.ToLower(args[0]) {
	case "hello":
		reply = "%2\r\n+proto\r\n:3\r\n+version\r\n+9.2.0\r\n"
	case "ping":
		reply = "+PONG\r\n"
		if len(args) > 1 {
			reply = "+" + args[1] + "\r\n"
		}
	default:
		reply = "+OK\r\n"
	}
	_, err := io.WriteString(c, reply)
	return err == nil
}

// Ack emits an exact subscribe/unsubscribe acknowledgment.
func Ack(c io.Writer, kind, topic string, count int) error {
	_, err := fmt.Fprintf(c, ">3\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n:%d\r\n", len(kind), kind, len(topic), topic, count)
	return err
}

// Message emits an exact-topic binary-safe publication frame.
func Message(c io.Writer, topic string, data []byte) error {
	_, err := fmt.Fprintf(c, ">3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(topic), topic, len(data), data)
	return err
}
