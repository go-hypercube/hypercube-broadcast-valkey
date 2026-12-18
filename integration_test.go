package valkey

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/broadcasttest"
)

// endpoint skips only when no explicit real-service test endpoint is configured.
func endpoint(t *testing.T) string {
	t.Helper()
	addr := os.Getenv("BROADCAST_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("set BROADCAST_TEST_VALKEY_ADDR for real Valkey tests")
	}
	return addr
}

func TestValkeyConformance(t *testing.T) {
	addr := endpoint(t)
	broadcasttest.RunFanout(t, func(t *testing.T) broadcast.Fanout {
		t.Helper()
		o := testOptions(addr)
		o.Fanout.Timeout = 0
		o.Fanout.Namespace = "test-" + rand.Text()
		return owned(t, o)
	})
}

func TestValkeyCrossInstanceAndNamespace(t *testing.T) {
	addr := endpoint(t)
	o := testOptions(addr)
	o.Fanout.Namespace = "test-" + rand.Text()
	a := owned(t, o)
	b := owned(t, o)
	o.Fanout.Namespace = "isolated-" + rand.Text()
	other := owned(t, o)
	s, err := a.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Subscribe(t.Context(), "room:1"); err != nil {
		t.Fatal(err)
	}
	e := event()
	e.ID = "isolated"
	if err = other.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	e.ID = "shared"
	if err = b.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	got, err := s.Receive(ctx)
	if err != nil || got.ID != "shared" {
		t.Fatalf("cross instance isolation: %+v %v", got, err)
	}
}
