package valkey

import (
	"bytes"
	"context"
	"crypto/tls"
	"net"
	"sync"
	"sync/atomic"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	sdk "github.com/valkey-io/valkey-go"
)

// connection owns a bootstrap transport and one dedicated command/session transport.
// Preparation and borrowed callbacks stay within the tracked public operation.
type connection struct {
	maximum     int                 // maximum bounds each complete event before native allocation.
	submitted   atomic.Bool         // submitted records entry into a physical PUBLISH write.
	client      sdk.Client          // client owns the native bootstrap client and blocking pool.
	native      sdk.DedicatedClient // native owns the sole dedicated command/session pipe.
	mu          sync.Mutex          // mu guards transport admission and concurrent interruption.
	sockets     []net.Conn          // sockets owns exactly two prepared transports per endpoint attempt.
	interrupted bool                // interrupted permanently prevents new writes or handoffs.
	closeOnce   sync.Once           // closeOnce releases native resources once after all users join.
}

// prepareTransport connects and verifies TLS before SDK handoff, honoring ctx.
func (c *connection) prepareTransport(ctx context.Context, addr string, n sdk.ClientOption) (net.Conn, error) {
	var raw net.Conn
	var err error
	if dial := n.DialCtxFn; dial != nil {
		raw, err = dial(ctx, addr, &n.Dialer, nil)
	} else {
		raw, err = n.Dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, safe("dial", err)
	}
	c.mu.Lock()
	interrupted := c.interrupted
	if !interrupted {
		c.sockets = append(c.sockets, raw)
	}
	c.mu.Unlock()
	if interrupted || ctx.Err() != nil {
		_ = raw.Close()
		return nil, safe("prepare canceled", broadcast.ErrClosed, ctx.Err())
	}
	if n.TLSConfig != nil {
		config := n.TLSConfig.Clone()
		if config.ServerName == "" {
			host, _, err := net.SplitHostPort(addr)
			if err != nil {
				_ = raw.Close()
				return nil, safe("TLS endpoint", err)
			}
			config.ServerName = host
		}
		secure := tls.Client(raw, config)
		if err = secure.HandshakeContext(ctx); err != nil {
			_ = raw.Close()
			return nil, safe("TLS handshake", err)
		}
		raw = secure
	}
	if err = ctx.Err(); err != nil {
		_ = raw.Close()
		return nil, err
	}
	return newIngress(&observedConn{Conn: raw, submitted: &c.submitted, owner: c}, c.maximum), nil
}

// newConnection performs bounded initial endpoint selection without publication
// retries, and fences all dials after the two owned transports are handed off.
func (f *Fanout) newConnection(ctx context.Context) (*connection, error) {
	var last error
	for _, addr := range f.options.ClientOptions.InitAddress {
		c := &connection{maximum: f.options.Fanout.MaxEventBytes}
		f.mu.Lock()
		f.connections[c] = true
		closed := f.closed
		f.mu.Unlock()
		if closed {
			c.interrupt()
			return c, broadcast.ErrClosed
		}
		n := f.options.ClientOptions
		n.InitAddress = []string{addr}
		first, err := c.prepareTransport(ctx, addr, n)
		if err != nil {
			last = err
			f.retire(c)
			if ctx.Err() != nil {
				return c, err
			}
			continue
		}
		second, err := c.prepareTransport(ctx, addr, n)
		if err != nil {
			last = err
			f.retire(c)
			if ctx.Err() != nil {
				return c, err
			}
			continue
		}
		prepared := []net.Conn{first, second}
		var index atomic.Int32
		n.DialCtxFn = func(dialCtx context.Context, _ string, _ *net.Dialer, _ *tls.Config) (net.Conn, error) {
			i := index.Add(1) - 1
			c.mu.Lock()
			interrupted := c.interrupted
			c.mu.Unlock()
			if i >= 2 || interrupted || dialCtx.Err() != nil {
				return nil, broadcast.ErrClosed
			}
			return prepared[i], nil
		}
		stop := interruptOnCancel(ctx, c)
		c.client, err = sdk.NewClient(n)
		if err == nil {
			c.native, _ = c.client.Dedicate()
			err = c.native.Do(ctx, c.native.B().Ping().Build()).Error()
		}
		stop()
		if err != nil {
			last = err
			f.retire(c)
			if ctx.Err() != nil {
				return c, err
			}
			continue
		}
		// The SDK keeps a bootstrap pipe in addition to its dedicated pipe. Closing
		// that unused socket cannot replace or reconnect the dedicated session.
		c.mu.Lock()
		bootstrap := c.sockets[0]
		c.mu.Unlock()
		_ = bootstrap.Close()
		return c, nil
	}
	return nil, safe("initial endpoint selection", last)
}

// interrupt stops all owned transports without waiting for borrowed work.
func (c *connection) interrupt() {
	c.mu.Lock()
	c.interrupted = true
	raw := append([]net.Conn(nil), c.sockets...)
	c.mu.Unlock()
	for _, socket := range raw {
		_ = socket.Close()
	}
}

// close joins/recycles native resources only when their users have returned.
func (c *connection) close() {
	c.closeOnce.Do(func() {
		c.interrupt()
		if c.native != nil {
			c.native.Close()
		}
		if c.client != nil {
			c.client.Close()
		}
	})
}

// retire releases the owner after native cleanup, never before user callbacks end.
func (f *Fanout) retire(c *connection) {
	if c == nil {
		return
	}
	c.close()
	f.mu.Lock()
	delete(f.connections, c)
	f.mu.Unlock()
}

// interruptOnCancel owns and joins its small cancellation callback. Stopping it
// before a successful phase returns prevents a temporary context ending a session.
func interruptOnCancel(ctx context.Context, c *connection) func() {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { defer close(done); c.interrupt() })
	return func() {
		if !stop() {
			<-done
		}
	}
}

// acquire serializes operations under the caller's cancellation budget.
func acquire(ctx context.Context, gate chan struct{}) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-gate:
		if err := ctx.Err(); err != nil {
			gate <- struct{}{}
			return err
		}
		return nil
	}
}

// observedConn marks submission only when the SDK actually starts a PUBLISH
// write. Handshake, pool checks and rejected replacement dials are not submission.
type observedConn struct {
	owner     *connection  // owner fences writes that cancellation already interrupted.
	net.Conn               // Conn is the verified plaintext connection above TLS.
	submitted *atomic.Bool // submitted belongs to the serialized publisher owner.
}

func (c *observedConn) Write(p []byte) (int, error) {
	c.owner.mu.Lock()
	interrupted := c.owner.interrupted
	c.owner.mu.Unlock()
	if interrupted {
		return 0, broadcast.ErrClosed
	}
	if len(p) >= len("*3\r\n$7\r\npublish\r\n") && bytes.EqualFold(p[:len("*3\r\n$7\r\npublish\r\n")], []byte("*3\r\n$7\r\npublish\r\n")) {
		c.submitted.Store(true)
	}
	return c.Conn.Write(p)
}
