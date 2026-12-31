// Package valkey provides bounded exact-channel Valkey Pub/Sub without automatic
// reconnect, publication replay, durable history, or delivery acknowledgments.
package valkey

import (
	"context"
	"sync"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// Fanout owns one serialized publication connection and independent sessions.
// It borrows callback dependencies until Close successfully joins their users.
type Fanout struct {
	options         Options              // options is a private normalized immutable snapshot.
	mu              sync.Mutex           // mu protects admission and resource registry; no callback runs locked.
	closed          bool                 // closed prevents new operations immediately upon first Close.
	life            context.Context      // life interrupts all owned operations at first Close.
	cancel          context.CancelFunc   // cancel ends life exactly once under mu.
	workers         sync.WaitGroup       // workers joins publications, establishments, changes and session owners.
	connections     map[*connection]bool // connections retains owners until actual cleanup.
	publisher       *connection          // publisher is protected by publicationGate only.
	publicationGate chan struct{}        // publicationGate serializes submission and establishment.
	joined          chan struct{}        // joined closes after every worker and native resource is released.
}

// New validates and snapshots options without dialing or starting workers.
func New(o Options) (*Fanout, error) {
	o, err := normalize(o)
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(context.Background())
	f := &Fanout{options: o, life: life, cancel: cancel, connections: make(map[*connection]bool), publicationGate: make(chan struct{}, 1), joined: make(chan struct{})}
	f.publicationGate <- struct{}{}
	return f, nil
}

// begin reserves owned work before Close can start waiting on its join.
func (f *Fanout) begin() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return broadcast.ErrClosed
	}
	f.workers.Add(1)
	return nil
}

// operation derives a finite caller budget and links the fanout lifetime.
func (f *Fanout) operation(parent context.Context) (context.Context, func()) {
	ctx, cancel := context.WithTimeout(parent, f.options.Fanout.Timeout)
	done := make(chan struct{})
	stop := context.AfterFunc(f.life, func() { defer close(done); cancel() })
	if f.life.Err() != nil {
		cancel()
	}
	return ctx, func() {
		if !stop() {
			<-done
		}
		cancel()
	}
}

// Close stops admission, interrupts sockets and joins owned work. Cleanup remains
// owned after a timeout; later Close calls continue joining the same cleanup.
func (f *Fanout) Close(ctx context.Context) error {
	f.mu.Lock()
	if !f.closed {
		f.closed = true
		f.cancel()
		go f.cleanup()
	}
	f.mu.Unlock()
	select {
	case <-f.joined:
		return nil
	default:
	}
	select {
	case <-f.joined:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// cleanup is owned by joined. First it interrupts transports, then waits for
// callers/receivers/callbacks, finally releases native SDK resources.
func (f *Fanout) cleanup() {
	f.mu.Lock()
	owners := make([]*connection, 0, len(f.connections))
	for c := range f.connections {
		owners = append(owners, c)
	}
	f.mu.Unlock()
	for _, c := range owners {
		c.interrupt()
	}
	f.workers.Wait()
	f.mu.Lock()
	owners = owners[:0]
	for c := range f.connections {
		owners = append(owners, c)
	}
	f.mu.Unlock()
	for _, c := range owners {
		c.close()
	}
	f.mu.Lock()
	clear(f.connections)
	f.publisher = nil
	f.mu.Unlock()
	close(f.joined)
}

// Publish submits a completed event once. A successful integer response including
// zero is submission success, never subscriber receipt. Uncertain calls are not retried.
func (f *Fanout) Publish(parent context.Context, e broadcast.Event) (telemetryResult0 error) {
	parent, telemetryFinish := broadcast.StartOperation(parent, f.options.
		Fanout.Instrumentation, "publish", "producer")
	defer telemetryFinish(&telemetryResult0)

	if err := f.begin(); err != nil {
		return err
	}
	defer f.workers.Done()
	if err := parent.Err(); err != nil {
		return err
	}
	ctx, cancel := f.operation(parent)
	defer cancel()
	raw, err := broadcast.EncodeEvent(e, f.options.Fanout.MaxEventBytes)
	if err != nil {
		return err
	}
	topic, err := broadcast.ChannelTopic(f.options.Fanout.Namespace, e.Channel)
	if err != nil {
		return err
	}
	if err = acquire(ctx, f.publicationGate); err != nil {
		return err
	}
	defer func() { f.publicationGate <- struct{}{} }()
	c := f.publisher
	if c == nil {
		c, err = f.newConnection(ctx)
		if err != nil {
			f.retire(c)
			return classify("establish publisher", err, false, ctx)
		}
		stop := interruptOnCancel(ctx, c)
		err = c.native.Do(ctx, c.native.B().Ping().Build()).Error()
		stop()
		if err != nil {
			f.retire(c)
			return classify("establish publisher", err, false, ctx)
		}
		f.publisher = c
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	c.submitted.Store(false)
	stop := interruptOnCancel(ctx, c)
	_, err = c.native.Do(ctx, c.native.B().Publish().Channel(topic).Message(string(raw)).Build()).ToInt64()
	stop()
	if err != nil {
		f.publisher = nil
		f.retire(c)
		return classify("publish", err, c.submitted.Load(), ctx)
	}
	return nil
}
