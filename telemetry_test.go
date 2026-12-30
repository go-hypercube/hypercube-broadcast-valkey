package valkey

import (
	"context"
	"strings"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast-valkey/internal/testkit"
)

// TestTraceCarrierIngress verifies the backend preserves bounded metadata through canonical queues.
func TestTraceCarrierIngress(t *testing.T) {
	e := event()
	e.Carrier = map[string]string{"traceparent": "parent"}
	raw, err := broadcast.EncodeEvent(e, 65536)
	if err != nil {
		t.Fatal(err)
	}
	srv := testkit.Start(t, func(c *testkit.Conn, args []string) bool {
		if strings.ToLower(args[0]) != "subscribe" {
			return testkit.DefaultReply(c, args)
		}
		if testkit.Ack(c, "subscribe", args[1], 1) != nil {
			return false
		}
		return testkit.Message(c, args[1], raw) == nil
	})
	f := owned(t, testOptions(srv.Addr))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	s, err := f.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Subscribe(ctx, "room:1"); err != nil {
		t.Fatal(err)
	}
	got, err := s.Receive(ctx)
	if err != nil || got.Carrier["traceparent"] != "parent" {
		t.Fatal(got, err)
	}
}
