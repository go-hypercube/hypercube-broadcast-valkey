package valkey

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// The publication gate is deliberately unavailable. No transport may be acquired
// while a caller waits for it, and that wait must honor the existing budget.
func TestPublicationGateWaitIsCancellable(t *testing.T) {
	var calls atomic.Int32
	o := testOptions("unused:1")
	o.ClientOptions.DialCtxFn = func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error) {
		calls.Add(1)
		return nil, io.ErrUnexpectedEOF
	}
	f := owned(t, o)
	<-f.publicationGate
	defer func() { f.publicationGate <- struct{}{} }()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	err := f.Publish(ctx, event())
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, broadcast.ErrSubmissionUncertain) {
		t.Fatal("gate cancellation misclassified", err)
	}
	if calls.Load() != 0 {
		t.Fatal("gate waiter dialed", calls.Load())
	}
}

// The full serialized event is charged, including its envelope. The exact byte
// boundary admits one event and delivery returns that reservation for reuse.
func TestQueueExactByteBoundaryAndRelease(t *testing.T) {
	endpoint := endpoint(t)
	raw, err := broadcast.EncodeEvent(event(), 65536)
	if err != nil {
		t.Fatal(err)
	}
	o := testOptions(endpoint)
	o.Fanout.MaxEventBytes = len(raw)
	o.Fanout.BufferBytes = len(raw)
	o.Fanout.BufferEvents = 2
	f := owned(t, o)
	s, err := f.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Subscribe(t.Context(), "room:1"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = f.Publish(t.Context(), event()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		_, err = s.Receive(ctx)
		cancel()
		if err != nil {
			t.Fatal("exact byte boundary rejected or charge leaked", err)
		}
	}
	for range 2 {
		if err = f.Publish(t.Context(), event()); err != nil {
			t.Fatal(err)
		}
	}
	_ = s.Subscribe(t.Context(), "byte-boundary-barrier")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err = s.Receive(ctx); !errors.Is(err, broadcast.ErrSlowConsumer) {
		t.Fatal("byte boundary overflow retained data", err)
	}
}
