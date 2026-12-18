package valkey

import (
	"bufio"
	"bytes"
	"errors"
	"math"
	"net"
	"strconv"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// ingressConn validates bounded RESP2/RESP3 headers before the SDK sees them. Bulk
// bodies stream directly; no event-sized duplicate buffer is retained here.
// Only the single SDK reader may call Read; writes/deadlines/Close stay native.
type ingressConn struct {
	net.Conn                // Conn is the already-verified plaintext transport (above TLS).
	reader    *bufio.Reader // reader permits at most 4096 bytes of socket read-ahead.
	maximum   int           // maximum bounds a MESSAGE's declared payload before allocation.
	pending   []byte        // pending holds one validated header, never a full event.
	stack     []int         // stack bounds nesting and counts remaining values in each array.
	body      int64         // body is the current bulk body and CRLF still to be read.
	tail      [2]byte       // tail verifies bulk body termination incrementally.
	capture   []byte        // capture holds at most the first small message-kind bulk.
	capturing bool          // capturing marks the first bulk of a top-level triple.
	message   bool          // message means the triple begins with the exact kind message.
	failed    error         // failed permanently fences malformed ingress.
	tokens    int           // tokens bounds total values per frame, not merely nesting depth.
	metadata  int64         // metadata bounds aggregate control bytes across one frame.
}

// newIngress takes ownership of framing reads on a verified transport.
func newIngress(c net.Conn, maximum int) *ingressConn {
	return &ingressConn{Conn: c, reader: bufio.NewReaderSize(c, 4096), maximum: maximum}
}

// complete counts a scalar/finished array and unwinds bounded container state.
func (c *ingressConn) complete() {
	for len(c.stack) > 0 {
		last := len(c.stack) - 1
		c.stack[last]--
		if c.stack[last] > 0 {
			return
		}
		c.stack = c.stack[:last]
	}
	c.message = false
}

// Read forwards only validated RESP framing; advertised payload limits are
// checked before returning their headers or waiting for an advertised body.
func (c *ingressConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if c.failed != nil {
		return 0, c.failed
	}
	if len(c.pending) > 0 {
		n := copy(p, c.pending)
		c.pending = c.pending[n:]
		return n, nil
	}
	if c.body > 0 {
		n, err := c.reader.Read(p[:min(int64(len(p)), c.body)])
		if c.capturing {
			c.capture = append(c.capture, p[:n]...)
		}
		for _, b := range p[:n] {
			c.tail[0] = c.tail[1]
			c.tail[1] = b
		}
		c.body -= int64(n)
		if err != nil {
			c.failed = err
			return n, err
		}
		if c.body == 0 {
			if c.tail != [2]byte{'\r', '\n'} {
				c.failed = broadcast.ErrInvalidEvent
				return 0, c.failed
			}
			if c.capturing {
				c.message = bytes.Equal(c.capture[:len(c.capture)-2], []byte("message"))
				c.capture = nil
				c.capturing = false
			}
			c.complete()
		}
		return n, nil
	}
	if len(c.stack) == 0 {
		c.tokens = 0
		c.metadata = 0
	}
	c.tokens++
	if c.tokens > 256 {
		c.failed = broadcast.ErrTooLarge
		return 0, c.failed
	}
	line, err := c.reader.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			err = broadcast.ErrTooLarge
		}
		c.failed = err
		return 0, err
	}
	if len(line) < 3 || line[len(line)-2] != '\r' {
		c.failed = broadcast.ErrInvalidEvent
		return 0, c.failed
	}
	c.metadata += int64(len(line))
	if c.metadata > 16384 {
		c.failed = broadcast.ErrTooLarge
		return 0, c.failed
	}
	switch line[0] {
	case '*', '>', '~', '%':
		count, err := strconv.ParseInt(string(line[1:len(line)-2]), 10, 64)
		if err != nil || count > 64 {
			c.failed = broadcast.ErrTooLarge
			break
		}
		if count < -1 {
			c.failed = broadcast.ErrInvalidEvent
			break
		}
		if len(c.stack) >= 8 {
			c.failed = broadcast.ErrTooLarge
			break
		}
		if line[0] == '%' && count > 0 {
			count *= 2
			if count > 64 {
				c.failed = broadcast.ErrTooLarge
				break
			}
		}
		if count <= 0 {
			c.complete()
		} else {
			if len(c.stack) == 0 {
				c.message = false
			}
			c.stack = append(c.stack, int(count))
		}
	case '$', '!', '=':
		length, err := strconv.ParseInt(string(line[1:len(line)-2]), 10, 64)
		if err != nil {
			c.failed = broadcast.ErrTooLarge
			break
		}
		limit := 4096
		if len(c.stack) == 1 && c.stack[0] == 1 && c.message {
			limit = c.maximum
		}
		if limit == 4096 && length > 0 {
			c.metadata += length
		}
		if c.metadata > 16384 {
			c.failed = broadcast.ErrTooLarge
			break
		}
		if length > int64(limit) || length > math.MaxInt64-2 {
			c.failed = broadcast.ErrTooLarge
			break
		}
		if length < -1 {
			c.failed = broadcast.ErrInvalidEvent
			break
		}
		if length < 0 {
			c.complete()
		} else {
			c.body = length + 2
			c.capturing = len(c.stack) == 1 && c.stack[0] == 3 && length <= 16
			c.capture = nil
		}
	case '+', '-', ':', '_', '#', ',', '(':
		c.complete()
	default:
		c.failed = broadcast.ErrInvalidEvent
	}
	if c.failed != nil {
		return 0, c.failed
	}
	c.pending = bytes.Clone(line)
	return c.Read(p)
}

// assert that the guard preserves the full native connection API.
var _ net.Conn = (*ingressConn)(nil)
