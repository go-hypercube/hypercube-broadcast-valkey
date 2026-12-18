package valkey

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/valkey-io/valkey-go"
)

// TestValkeyDedicatedHookCapability characterizes the pinned native lifecycle:
// one bootstrap transport plus one dedicated transport, acknowledged hooks and
// a terminal channel that joins hooks after interruption. It is not the driver.
func TestValkeyDedicatedHookCapability(t *testing.T) {
	addr := os.Getenv("BROADCAST_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("set BROADCAST_TEST_VALKEY_ADDR for real Valkey tests")
	}
	var dials atomic.Int32
	var sockets []net.Conn
	native, err := sdk.NewClient(sdk.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true, DisableCache: true, DisableRetry: true, DisableAutoPipelining: true, PipelineMultiplex: -1, BlockingPoolSize: 1, ClientSetInfo: []string{}, DialCtxFn: func(ctx context.Context, addr string, d *net.Dialer, _ *tls.Config) (net.Conn, error) {
		dials.Add(1)
		raw, err := d.DialContext(ctx, "tcp", addr)
		if err == nil {
			sockets = append(sockets, raw)
		}
		return raw, err
	}})
	if err != nil {
		if native != nil {
			native.Close()
		}
		t.Fatal(err)
	}
	defer native.Close()
	dedicated, release := native.Dedicate()
	defer release()
	defer dedicated.Close()
	ack := make(chan sdk.PubSubSubscription, 4)
	messages := make(chan sdk.PubSubMessage, 1)
	terminal := dedicated.SetPubSubHooks(sdk.PubSubHooks{OnSubscription: func(s sdk.PubSubSubscription) { ack <- s }, OnMessage: func(m sdk.PubSubMessage) { messages <- m }})
	topic := "hypercube.broadcast.capability." + rand.Text()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err = dedicated.Do(ctx, dedicated.B().Subscribe().Channel(topic).Build()).Error(); err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-ack:
		if s.Kind != "subscribe" || s.Channel != topic {
			t.Fatal("wrong ack")
		}
	case <-ctx.Done():
		t.Fatal("missing ack")
	}
	if err = dedicated.Do(ctx, dedicated.B().Publish().Channel(topic).Message("capability-only").Build()).Error(); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-messages:
		if m.Channel != topic || m.Message != "capability-only" {
			t.Fatal("wrong exact message")
		}
	case <-ctx.Done():
		t.Fatal("missing hook message")
	}
	if dials.Load() != 2 {
		t.Fatalf("expected bootstrap and dedicated transports, got %d", dials.Load())
	}
	for _, raw := range sockets {
		_ = raw.Close()
	}
	for {
		select {
		case _, ok := <-terminal:
			if !ok {
				return
			}
		case <-ctx.Done():
			t.Fatal("hooks did not terminate")
		}
	}
}
