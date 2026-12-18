package valkey

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// readerConn provides deterministic inbound bytes without network scheduling.
type readerConn struct {
	net.Conn
	reader io.Reader
}

func (c readerConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

func TestIngressAdvertisedLength(t *testing.T) {
	for _, wire := range []string{">3\r\n$7\r\nmessage\r\n$1\r\nx\r\n$999999999\r\n", "$999999999999999999999999999999\r\n", "*99999999\r\n"} {
		guard := newIngress(readerConn{reader: bytes.NewBufferString(wire)}, 100)
		_, err := io.ReadAll(guard)
		if !errors.Is(err, broadcast.ErrTooLarge) {
			t.Fatalf("declared length not rejected: %v", err)
		}
	}
}

func TestIngressPreservesFrames(t *testing.T) {
	wire := ">3\r\n$7\r\nmessage\r\n$1\r\nx\r\n$4\r\nnull\r\n*3\r\n$9\r\nsubscribe\r\n$1\r\nx\r\n:1\r\n+PONG\r\n"
	guard := newIngress(readerConn{reader: bytes.NewBufferString(wire)}, 4)
	raw, err := io.ReadAll(guard)
	if err != nil || string(raw) != wire {
		t.Fatalf("guard corrupts frames: %q %v", raw, err)
	}
}

func TestIngressBoundedMetadataAndFraming(t *testing.T) {
	for _, wire := range []string{"+" + string(bytes.Repeat([]byte{'x'}, 4097)) + "\r\n", "*1\r\n*1\r\n*1\r\n*1\r\n*1\r\n*1\r\n*1\r\n*1\r\n*1\r\n", "$3\r\nabcxx"} {
		guard := newIngress(readerConn{reader: bytes.NewBufferString(wire)}, 100)
		if _, err := io.ReadAll(guard); err == nil {
			t.Fatal("malformed metadata accepted")
		}
	}
}

func TestIngressRejectsBeforeWaitingForBody(t *testing.T) {
	a, b := net.Pipe()
	defer func() { _ = a.Close() }()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = b.Close() }()
		_, _ = io.WriteString(b, ">3\r\n$7\r\nmessage\r\n$1\r\nx\r\n$999999999\r\n")
	}()
	if err := a.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	_, err := io.ReadAll(newIngress(a, 100))
	if !errors.Is(err, broadcast.ErrTooLarge) {
		t.Fatal(err)
	}
	<-done
}
