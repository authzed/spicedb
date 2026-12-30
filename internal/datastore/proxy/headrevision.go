package proxy

import (
	"context"
	"sync"
	"time"

	"github.com/authzed/spicedb/pkg/datastore"
)

// defaultHeadRevisionTimeout is the maximum time for one shared HeadRevision
// call. The call does not stop when its callers stop. Thus, without a limit,
// a call that does not return blocks all later callers.
const defaultHeadRevisionTimeout = 10 * time.Second

// headRevisionGroup shares HeadRevision calls between concurrent callers.
// A caller shares only a call that starts after the caller arrives.
//
// It is like singleflight, but a caller does not join the call in progress.
// The caller waits for the next call. Callers still share calls, but each
// caller gets a revision that was read after the caller asked.
//
// A head revision must include all writes that were acknowledged before the
// caller asked for it. A call that is in progress can read the head before
// such a write commits. Thus a caller that arrives during a call waits for the
// next call. All callers that arrive during one call share the next call.
// A burst of callers causes a maximum of two datastore calls.
//
// For example, with callers A to D. Time goes to the right. * is when a
// caller arrives, and @ is when it gets its result:
//
//	    |----call 1----|----call 2----|----call 3----|
//	A   *--------------@
//	B       *-------------------------@
//	C            *--------------------@
//	D                        *-----------------------@
//
// A starts call 1. B and C arrive during call 1, so they wait for call 2 and
// share it. D arrives during call 2, so it waits for call 3. Singleflight
// gives B and C the result of call 1. That result can be from before a write
// that B or C saw acknowledged.
type headRevisionGroup struct {
	fetch   func(ctx context.Context) (datastore.RevisionWithSchemaHash, error)
	timeout time.Duration

	mu      sync.Mutex
	running bool              // GUARDED_BY(mu); true while run executes
	next    *headRevisionCall // GUARDED_BY(mu); the call that new callers join, not started
}

type headRevisionCall struct {
	// ctx has the values of the first caller, but not its cancellation.
	ctx context.Context

	done chan struct{}
	rev  datastore.RevisionWithSchemaHash
	err  error
}

// do returns a head revision from a call that starts after do is called.
func (g *headRevisionGroup) do(ctx context.Context) (datastore.RevisionWithSchemaHash, error) {
	g.mu.Lock()
	// Join the queued call, or queue a new call. The queued call has not
	// started, so it reads the head after this caller arrived.
	c := g.next
	if c == nil {
		c = &headRevisionCall{ctx: context.WithoutCancel(ctx), done: make(chan struct{})}
		g.next = c
	}
	// If the run loop is not active, start it. An active loop takes g.next
	// after its current call.
	if !g.running {
		g.running = true
		go g.run()
	}
	g.mu.Unlock()

	// Return when the call is done or when the caller stops waiting. If the
	// caller stops, the call continues for the other callers.
	select {
	case <-c.done:
		return c.rev, c.err
	case <-ctx.Done():
		return datastore.RevisionWithSchemaHash{Revision: datastore.NoRevision}, ctx.Err()
	}
}

// run makes calls one at a time. It stops when no call is queued.
func (g *headRevisionGroup) run() {
	for {
		g.mu.Lock()
		// Take the queued call. After this, no new caller can join it.
		c := g.next
		g.next = nil
		if c == nil {
			g.running = false
			g.mu.Unlock()
			return
		}
		g.mu.Unlock()

		// Make the call outside the lock, so that new callers can queue the
		// next call while this call runs.
		g.call(c)
	}
}

func (g *headRevisionGroup) call(c *headRevisionCall) {
	ctx, cancel := context.WithTimeout(c.ctx, g.timeout)
	defer cancel()

	// This is the only write of c.rev and c.err. Callers read them only after
	// <-c.done, and the close orders the writes before the reads. Thus all
	// callers of the call get the same result.
	c.rev, c.err = g.fetch(ctx)

	// Close, not send, so that all callers that wait for the call wake up.
	close(c.done)
}
