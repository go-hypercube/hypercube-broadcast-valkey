package valkey

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast-valkey/internal/testkit"
	sdk "github.com/valkey-io/valkey-go"
)

// testOptions targets an explicit endpoint with finite budgets.
func testOptions(addr string) Options {
	return Options{Fanout: broadcast.FanoutOptions{Namespace: "test", Timeout: time.Second}, ClientOptions: sdk.ClientOption{InitAddress: []string{addr}}}
}

// event is an already-completed envelope independent of Service.
func event() broadcast.Event {
	return broadcast.Event{ID: "test-1", Channel: "room:1", Name: "changed", Time: time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC), Data: []byte(`null`)}
}

// owned registers a bounded join independent of test lifetime cancellation.
func owned(t *testing.T, o Options) *Fanout {
	t.Helper()
	f, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := f.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return f
}

func TestPublishClassificationsAndNoRetry(t *testing.T) {
	for _, mode := range []string{"zero", "reject", "lost"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			srv := testkit.Start(t, func(c *testkit.Conn, args []string) bool {
				if strings.ToLower(args[0]) != "publish" {
					return testkit.DefaultReply(c, args)
				}
				calls.Add(1)
				switch mode {
				case "zero":
					_, _ = io.WriteString(c, ":0\r\n")
					return true
				case "reject":
					_, _ = io.WriteString(c, "-NOPERM private-password private-topic\r\n")
					return true
				default:
					return false
				}
			})
			f := owned(t, testOptions(srv.Addr))
			err := f.Publish(t.Context(), event())
			switch mode {
			case "zero":
				if err != nil {
					t.Fatal(err)
				}
			case "reject":
				var native *sdk.ValkeyError
				if !errors.Is(err, broadcast.ErrRejected) || errors.Is(err, broadcast.ErrSubmissionUncertain) || !errors.As(err, &native) {
					t.Fatal(err)
				}
				if strings.Contains(err.Error(), "private") {
					t.Fatal("backend error leaked")
				}
			case "lost":
				if !errors.Is(err, broadcast.ErrSubmissionUncertain) || !errors.Is(err, broadcast.ErrUnavailable) {
					t.Fatal(err)
				}
			}
			if calls.Load() != 1 {
				t.Fatalf("PUBLISH attempts: %d", calls.Load())
			}
		})
	}
}

func TestBlockedPublishAndGateCancellation(t *testing.T) {
	entered := make(chan struct{})
	var calls atomic.Int32
	srv := testkit.Start(t, func(c *testkit.Conn, args []string) bool {
		if strings.ToLower(args[0]) != "publish" {
			return testkit.DefaultReply(c, args)
		}
		calls.Add(1)
		close(entered)
		<-c.Context.Done()
		return false
	})
	f := owned(t, testOptions(srv.Addr))
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() { result <- f.Publish(ctx, event()) }()
	<-entered
	gateCtx, gateCancel := context.WithCancel(t.Context())
	gateCancel()
	if err := f.Publish(gateCtx, event()); !errors.Is(err, context.Canceled) || errors.Is(err, broadcast.ErrSubmissionUncertain) {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, broadcast.ErrSubmissionUncertain) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("publication did not stop")
	}
	if calls.Load() != 1 {
		t.Fatal("gate waiter submitted")
	}
}

func TestUnavailableAndPreSubmissionCancellation(t *testing.T) {
	o := testOptions("unused:1")
	o.ClientOptions.DialCtxFn = func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error) {
		return nil, io.ErrUnexpectedEOF
	}
	f := owned(t, o)
	if err := f.Publish(t.Context(), event()); !errors.Is(err, broadcast.ErrUnavailable) || errors.Is(err, broadcast.ErrSubmissionUncertain) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := f.Publish(ctx, event()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// responseCancelConn cancels immediately after a successful integer reaches
// userspace, before the SDK parses it. The observed response must still win.
type responseCancelConn struct {
	net.Conn
	cancel context.CancelFunc
}

func (c *responseCancelConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if strings.Contains(string(p[:n]), ":0\r\n") {
		c.cancel()
	}
	return n, err
}

func TestObservedPublishSuccessWinsCancellation(t *testing.T) {
	srv := testkit.Start(t, func(c *testkit.Conn, args []string) bool {
		if strings.ToLower(args[0]) == "publish" {
			_, err := io.WriteString(c, ":0\r\n")
			return err == nil
		}
		return testkit.DefaultReply(c, args)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	o := testOptions(srv.Addr)
	o.ClientOptions.DialCtxFn = func(ctx context.Context, addr string, _ *net.Dialer, _ *tls.Config) (net.Conn, error) {
		raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		return &responseCancelConn{Conn: raw, cancel: cancel}, nil
	}
	f := owned(t, o)
	if err := f.Publish(ctx, event()); err != nil {
		t.Fatalf("observed success lost: %v", err)
	}
}

func TestClosedIdlePublisherIsUnavailableBeforeSubmission(t *testing.T) {
	var calls atomic.Int32
	srv := testkit.Start(t, func(c *testkit.Conn, args []string) bool {
		if strings.ToLower(args[0]) != "publish" {
			return testkit.DefaultReply(c, args)
		}
		calls.Add(1)
		_, err := io.WriteString(c, ":0\r\n")
		return err == nil
	})
	f := owned(t, testOptions(srv.Addr))
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	f.publisher.interrupt()
	err := f.Publish(t.Context(), event())
	if !errors.Is(err, broadcast.ErrUnavailable) || errors.Is(err, broadcast.ErrSubmissionUncertain) {
		t.Fatalf("unsent publication classified uncertain: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatal("unexpected publication attempt")
	}
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal("fresh later call could not connect", err)
	}
	if calls.Load() != 2 {
		t.Fatal("later publication missing")
	}
}

func TestCloseRetainsUncooperativeDialer(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	o := testOptions("unused:1")
	o.ClientOptions.DialCtxFn = func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error) {
		close(entered)
		<-release
		return nil, io.ErrUnexpectedEOF
	}
	f := owned(t, o)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- f.Publish(ctx, event()) }()
	<-entered
	cancel()
	budget, done := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer done()
	if err := f.Close(budget); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close released a running borrowed dialer: %v", err)
	}
	unblock()
	if err := <-result; err == nil {
		t.Fatal("failed dial succeeded")
	}
	if err := f.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}
