package valkey

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"testing"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	sdk "github.com/valkey-io/valkey-go"
)

func TestConstructorNoDialAndSnapshot(t *testing.T) {
	called := false
	addresses := []string{"127.0.0.1:1"}
	protos := []string{"original"}
	o := Options{Fanout: broadcast.FanoutOptions{Namespace: "test"}, ClientOptions: sdk.ClientOption{InitAddress: addresses, TLSConfig: &tls.Config{NextProtos: protos}, DialCtxFn: func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error) {
		called = true
		return nil, errors.New("dial")
	}}}
	f := owned(t, o)
	addresses[0] = "mutated"
	protos[0] = "mutated"
	if called || f.options.ClientOptions.InitAddress[0] != "127.0.0.1:1" || f.options.ClientOptions.TLSConfig.NextProtos[0] != "original" {
		t.Fatal("constructor dialed or borrowed mutable options")
	}
}

func TestDialerMutableConfigurationSnapshot(t *testing.T) {
	local := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1234}
	original := errors.New("original resolver")
	resolver := &net.Resolver{PreferGo: true, Dial: func(context.Context, string, string) (net.Conn, error) { return nil, original }}
	o := testOptions("unused:1")
	o.ClientOptions.Dialer.LocalAddr = local
	o.ClientOptions.Dialer.Resolver = resolver
	o.ClientOptions.DialCtxFn = func(ctx context.Context, _ string, dialer *net.Dialer, _ *tls.Config) (net.Conn, error) {
		addr := dialer.LocalAddr.(*net.TCPAddr)
		if addr.IP.String() != "127.0.0.1" || addr.Port != 1234 {
			t.Fatal("local binding changed after constructor")
		}
		if !dialer.Resolver.PreferGo || dialer.Resolver.StrictErrors {
			t.Fatal("resolver policy changed after constructor")
		}
		if _, err := dialer.Resolver.Dial(ctx, "tcp", "unused"); !errors.Is(err, original) {
			t.Fatal("resolver callback replaced after constructor")
		}
		return nil, original
	}
	f := owned(t, o)
	local.IP[0] = 99
	local.Port = 5678
	resolver.PreferGo = false
	resolver.StrictErrors = true
	resolver.Dial = func(context.Context, string, string) (net.Conn, error) { return nil, errors.New("mutated") }
	if err := f.Publish(t.Context(), event()); !errors.Is(err, original) {
		t.Fatal(err)
	}
}
