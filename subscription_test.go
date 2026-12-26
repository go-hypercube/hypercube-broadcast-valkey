package valkey

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast-valkey/internal/testkit"
	sdk "github.com/valkey-io/valkey-go"
)

func TestAcknowledgmentAndFailedMultiChannelChange(t *testing.T) {
	for _, mode := range []string{"ack", "partial", "mismatch", "oversize", "disconnect"} {
		t.Run(mode, func(t *testing.T) {
			var dials atomic.Int32
			srv := testkit.Start(t, func(c *testkit.Conn, args []string) bool {
				switch strings.ToLower(args[0]) {
				case "hello":
					dials.Add(1)
					return testkit.DefaultReply(c, args)
				case "subscribe":
					for _, topic := range args[1:] {
						c.SubscriptionCount++
						if mode == "partial" && c.SubscriptionCount > 1 {
							_, _ = io.WriteString(c, "-NOPERM private-topic\r\n")
							return true
						}
						if err := testkit.Ack(c, "subscribe", topic, c.SubscriptionCount); err != nil {
							return false
						}
					}
					switch mode {
					case "mismatch":
						raw, _ := broadcast.EncodeEvent(event(), 65536)
						_ = testkit.Message(c, "wrong-topic", raw)
					case "oversize":
						_, _ = io.WriteString(c, ">3\r\n$7\r\nmessage\r\n$1\r\nx\r\n$999999999\r\n")
					case "disconnect":
						return false
					}
					return true
				default:
					return testkit.DefaultReply(c, args)
				}
			})
			f := owned(t, testOptions(srv.Addr))
			s, err := f.Open(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			err = s.Subscribe(ctx, "room:1", "room:2")
			if mode == "ack" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if mode == "partial" && err == nil {
				t.Fatal("partial change acknowledged")
			}
			if mode != "partial" && err != nil && !errors.Is(err, broadcast.ErrUnavailable) && !errors.Is(err, broadcast.ErrInvalidEvent) && !errors.Is(err, broadcast.ErrTooLarge) {
				t.Fatal(err)
			}
			_, recvErr := s.Receive(ctx)
			if recvErr == nil || errors.Is(recvErr, context.DeadlineExceeded) {
				t.Fatalf("session not invalidated: %v", recvErr)
			}
			if dials.Load() != 2 {
				t.Fatalf("session reconnected %d times", dials.Load())
			}
		})
	}
}

func TestChangesWaitForEveryAcknowledgment(t *testing.T) {
	first := make(chan struct{})
	var firstAck atomic.Bool
	release := make(chan struct{})
	defer close(release)
	srv := testkit.Start(t, func(c *testkit.Conn, args []string) bool {
		if strings.ToLower(args[0]) != "subscribe" {
			return testkit.DefaultReply(c, args)
		}
		// The SDK can queue one command per channel before cancellation.
		// Acknowledge only the first; closing the release barrier during teardown
		// must not acknowledge a second command or close the signal twice.
		if firstAck.CompareAndSwap(false, true) {
			_ = testkit.Ack(c, "subscribe", args[1], 1)
			close(first)
		}
		select {
		case <-release:
		case <-c.Context.Done():
			return false
		}
		return true
	})
	f := owned(t, testOptions(srv.Addr))
	s, err := f.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() { result <- s.Subscribe(ctx, "room:1", "room:2") }()
	<-first
	select {
	case err := <-result:
		t.Fatalf("returned before all acks: %v", err)
	default:
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("change cancellation stuck")
	}
	if _, err = s.Receive(t.Context()); err == nil {
		t.Fatal("canceled change left session usable")
	}
}

// Canonical storage prevents harmless whitespace from escaping queue byte charges.
func TestCanonicalIngressQueueStorage(t *testing.T) {
	e := event()
	e.Data = []byte(`{"x":` + strings.Repeat(" ", 30000) + `1}`)
	raw, err := broadcast.EncodeEvent(e, 65536)
	if err != nil {
		t.Fatal(err)
	}
	raw = []byte(strings.Replace(string(raw), `{"x":1}`, string(e.Data), 1))
	srv := testkit.Start(t, func(c *testkit.Conn, args []string) bool {
		if strings.ToLower(args[0]) != "subscribe" {
			return testkit.DefaultReply(c, args)
		}
		if err := testkit.Ack(c, "subscribe", args[1], 1); err != nil {
			return false
		}
		return testkit.Message(c, args[1], raw) == nil
	})
	f := owned(t, testOptions(srv.Addr))
	s, err := f.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Subscribe(t.Context(), "room:1"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	got, err := s.Receive(ctx)
	if err != nil || string(got.Data) != `{"x":1}` {
		t.Fatalf("noncanonical retained payload: %d bytes, %v", len(got.Data), err)
	}
}

func TestIdleDisconnectCannotRedial(t *testing.T) {
	disconnect := make(chan struct{})
	defer func() {
		select {
		case <-disconnect:
		default:
			close(disconnect)
		}
	}()
	var handshakes atomic.Int32
	srv := testkit.Start(t, func(c *testkit.Conn, args []string) bool {
		switch strings.ToLower(args[0]) {
		case "hello":
			handshakes.Add(1)
			return testkit.DefaultReply(c, args)
		case "subscribe":
			if err := testkit.Ack(c, "subscribe", args[1], 1); err != nil {
				return false
			}
			select {
			case <-disconnect:
			case <-c.Context.Done():
			}
			return false
		default:
			return testkit.DefaultReply(c, args)
		}
	})
	f := owned(t, testOptions(srv.Addr))
	s, err := f.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Subscribe(t.Context(), "room:1"); err != nil {
		t.Fatal(err)
	}
	close(disconnect)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err = s.Receive(ctx); !errors.Is(err, broadcast.ErrUnavailable) {
		t.Fatalf("idle interruption not terminal: %v", err)
	}
	if err = f.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if handshakes.Load() != 2 {
		t.Fatalf("hidden session recovery: %d connections", handshakes.Load())
	}
}

func TestRejectedSubscriptionClassifiesDefinitiveNativeError(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprint(partial), func(t *testing.T) {
			srv := testkit.Start(t, func(c *testkit.Conn, args []string) bool {
				if strings.ToLower(args[0]) != "subscribe" {
					return testkit.DefaultReply(c, args)
				}
				if partial && c.SubscriptionCount == 0 {
					c.SubscriptionCount++
					return testkit.Ack(c, "subscribe", args[1], 1) == nil
				}
				_, err := io.WriteString(c, "-NOPERM private-channel private-password\r\n")
				return err == nil
			})
			f := owned(t, testOptions(srv.Addr))
			s, err := f.Open(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			err = s.Subscribe(t.Context(), "room:1", "room:2")
			var native *sdk.ValkeyError
			if !errors.Is(err, broadcast.ErrRejected) || errors.Is(err, broadcast.ErrSubmissionUncertain) || !errors.As(err, &native) {
				t.Fatalf("definitive subscription rejection misclassified: %v", err)
			}
			if strings.Contains(err.Error(), "private") {
				t.Fatal("raw rejection printed")
			}
		})
	}
}
