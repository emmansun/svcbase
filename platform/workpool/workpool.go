// Package workpool runs accepted work off the caller's goroutine with a fixed
// number of workers and one bounded queue.
//
// It is a runtime primitive rather than a feature: the caller decides the shape
// through Options and knows what the tasks are; the pool owns the goroutines, the
// queue, the stop and the wait. Nothing here names a task, a message or a
// queue beyond what the caller put in Options.
//
// A pool is built once and lives as long as its Base context. Cancelling Base
// stops the workers and aborts the task each is running, provided the task
// honours the context it was handed; Wait then reports when they have all left.
package workpool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
)

// ErrFull is the answer when there is no room: the backlog for work offered to
// the pool, the continuation places for what accepted work hands back. The
// caller has not yet told anyone the work was accepted, so refusing here is what
// keeps the number it answers with true.
var ErrFull = errors.New("workpool: the queue is full")

// Options is the pool's shape. The zero value is one worker with no queue: it
// takes a task only while the worker is free and refuses it otherwise.
type Options struct {
	// Base is the context the workers live under. Cancelling it stops them.
	Base context.Context
	// Limit is how many tasks may run at once. Values below one are one, the
	// only bound that cannot deadlock.
	Limit int
	// Backlog is how many accepted tasks may wait for a worker. Zero is an
	// unbuffered queue: a task is taken only by a worker free at that moment.
	// Negative values are zero. It bounds new work only; a continuation has
	// places of its own (see SubmitContinuation).
	Backlog int
	// Logger receives the one refusal line; a nil logger discards it.
	Logger *slog.Logger
	// Name identifies this pool in a log line, so two pools are told apart.
	Name string
}

// Pool is a fixed number of goroutines draining two queues: the backlog work is
// offered to, and the places accepted work hands itself back to.
//
// A submission neither waits nor grows a queue: the pool takes the task when
// there is room and refuses it with ErrFull when there is not. The caller's
// answer and the pool's state therefore cannot disagree. A pool whose base
// context is done, or a submission whose own context is already done, takes
// nothing.
type Pool struct {
	base   context.Context
	name   string
	logger *slog.Logger

	// tasks is the backlog: work offered to the pool.
	tasks chan func()
	// carry holds what accepted work handed back when its turn ended - the rest
	// of a pass that spent its budget. It is a queue of its own because the
	// backlog is full exactly when a hand-over is needed, and a refusal there
	// would leave the pass holding the worker it was trying to yield.
	carry   chan func()
	workers sync.WaitGroup
}

// New starts the workers. They block on the queue, so a pool that is built and
// never handed a task costs one parked goroutine per worker.
func New(options Options) *Pool {
	base := options.Base
	if base == nil {
		base = context.Background()
	}
	limit := options.Limit
	if limit < 1 {
		limit = 1
	}
	backlog := options.Backlog
	if backlog < 0 {
		backlog = 0
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	name := options.Name
	if name == "" {
		name = "workpool"
	}
	pool := &Pool{
		base:   base,
		name:   name,
		logger: logger,
		tasks:  make(chan func(), backlog),
		// One place per pass the pool can be holding: a worker's pass plus the
		// backlog it came from. An ordinary hand-over therefore finds room even
		// though the backlog it came from was full.
		carry: make(chan func(), limit+backlog),
	}
	pool.workers.Add(limit)
	for i := 0; i < limit; i++ {
		go pool.work()
	}
	return pool
}

// Submit offers one task to the pool and reports whether it was taken. It never
// waits: an admission that could block would let a request outlive the answer it
// is part of, and the work would then start after the caller had given up.
//
// The two contexts decide admission only and are not handed to the task. ctx is
// the caller's - the request that asked for the task - and base is the pool's
// lifetime.
func (p *Pool) Submit(ctx context.Context, task func()) error {
	if err := p.openTo(ctx); err != nil {
		return err
	}
	select {
	case p.tasks <- task:
		return nil
	default:
		return ErrFull
	}
}

// SubmitContinuation offers the rest of work the pool already accepted: a pass
// that reached its budget hands back what it did not reach, and the pool runs it
// when a worker is free instead of keeping the worker the pass held.
//
// It takes a place of its own rather than the backlog, because the backlog is
// full exactly when a hand-over is needed. Those places are bounded too - one per
// pass the pool can be holding, the workers plus the backlog - so a batch that
// keeps handing back cannot grow without limit. The workers drain the two in
// turn (see work), so a continuation neither starves new work nor is starved by
// it.
//
// Like Submit it never waits. A pool with every place taken, or one already
// stopped, refuses; the caller keeps what it has rather than losing it.
func (p *Pool) SubmitContinuation(ctx context.Context, task func()) error {
	if err := p.openTo(ctx); err != nil {
		return err
	}
	select {
	case p.carry <- task:
		return nil
	default:
		return ErrFull
	}
}

// openTo answers whether the pool may take a task on behalf of ctx: not once the
// request is gone, and not once the pool is stopped.
func (p *Pool) openTo(ctx context.Context) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("workpool: the task was not offered: %w", err)
		}
	}
	select {
	case <-p.base.Done():
		p.refuse(ctx, p.base.Err())
		return fmt.Errorf("workpool: the pool is stopped: %w", p.base.Err())
	default:
		return nil
	}
}

// refuse records a task the stopped pool did not take. The line names the pool
// and never the task: the pool does not know what the task was about. The
// caller's context is passed through because a refusal belongs to the request
// that offered the work; a nil one is the pool's own, which carries nothing.
func (p *Pool) refuse(ctx context.Context, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.logger.WarnContext(ctx, "workpool: a task was not queued because the pool is stopped",
		"pool", p.name, "error", err.Error())
}

// Wait blocks until every worker has stopped, or until the budget runs out. It
// does not stop the pool; the caller cancels Base first. A pool that was never
// handed a task returns immediately, because its workers are already parked.
func (p *Pool) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		p.workers.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// work drains both queues until the pool is stopped. Each round asks one queue
// before the other and the preference swaps every round, so the two take turns: a
// flood of new work cannot keep a continuation out, and a batch that keeps
// handing its rest back cannot keep new work out. A task taken just as the base
// context ends runs on a cancelled context, so it returns without writing rather
// than finishing work the caller can no longer track.
func (p *Pool) work() {
	defer p.workers.Done()
	preferCarry := false
	for {
		task, running := p.take(preferCarry)
		if !running {
			return
		}
		preferCarry = !preferCarry
		task()
	}
}

// take returns the next task to run, asking the queue preferCarry names before
// the other, and reports whether the pool is still running. With both queues
// empty it waits on both.
func (p *Pool) take(preferCarry bool) (func(), bool) {
	preferred, other := p.tasks, p.carry
	if preferCarry {
		preferred, other = p.carry, p.tasks
	}
	select {
	case task := <-preferred:
		return task, true
	default:
	}
	select {
	case task := <-preferred:
		return task, true
	case task := <-other:
		return task, true
	case <-p.base.Done():
		return nil, false
	}
}
