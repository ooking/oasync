package oasync

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

// Config. An empty Queues map creates a producer without background workers.
type Config struct {
	Queues     map[string]int
	Timeout    time.Duration
	Logger     *slog.Logger
	Middleware func(context.Context, Info, func(context.Context) error) error
}

// Info deliberately omits the task payload.
type Info struct {
	ID          int64
	Kind, Queue string
	Attempt     int
}

type middleware struct {
	river.MiddlewareDefaults
	cfg Config
}

func (m middleware) Work(ctx context.Context, j *rivertype.JobRow, next func(context.Context) error) error {
	return m.cfg.Middleware(ctx, Info{j.ID, j.Kind, j.Queue, j.Attempt}, next)
}

// Producer is the small interface needed by callers that enqueue jobs.
type Producer interface {
	Enqueue(context.Context, Task, Options) (int64, error)
}
type TxProducer[TX any] interface {
	Producer
	EnqueueTx(context.Context, TX, Task, Options) (int64, error)
}

type Client[TX any] struct {
	driver  Driver[TX]
	client  *river.Client[TX]
	consume bool
}

// New constructs a client without starting it. A producer may omit the registry.
func New[TX any](d Driver[TX], cfg Config, r *Registry) (*Client[TX], error) {
	if d.backend == nil {
		return nil, errDriver
	}
	rc := &river.Config{Logger: cfg.Logger, JobTimeout: cfg.Timeout, PollOnly: d.poll}
	if cfg.Middleware != nil {
		rc.Middleware = []rivertype.Middleware{&middleware{cfg: cfg}}
	}
	if r != nil {
		rc.Workers = r.workers
	}
	if len(cfg.Queues) > 0 {
		if r == nil || len(r.kinds) == 0 {
			return nil, errors.New("oasync: consumers require registered handlers")
		}
		rc.Queues = make(map[string]river.QueueConfig, len(cfg.Queues))
		for name, n := range cfg.Queues {
			if n < 1 {
				return nil, errors.New("oasync: concurrency must be positive")
			}
			rc.Queues[name] = river.QueueConfig{MaxWorkers: n}
		}
		rc.PeriodicJobs = r.periodic
	}
	c, err := river.NewClient(d.backend, rc)
	if err != nil {
		return nil, err
	}
	if r != nil {
		r.frozen = true
	}
	return &Client[TX]{driver: d, client: c, consume: len(cfg.Queues) > 0}, nil
}

func (q *Client[TX]) Start(ctx context.Context) error {
	if !q.consume {
		return nil
	}
	return q.client.Start(ctx)
}

// Stop drains active work and reserves the last two seconds for cancellation.
func (q *Client[TX]) Stop(ctx context.Context) error {
	if !q.consume {
		return nil
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return q.client.Stop(ctx)
	}
	drain, cancel := context.WithDeadline(ctx, deadline.Add(-2*time.Second))
	defer cancel()
	if err := q.client.Stop(drain); !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return q.client.StopAndCancel(ctx)
}

func enqueue(task Task, opts Options, insert func(*river.InsertOpts) (*rivertype.JobInsertResult, error)) (int64, error) {
	if task == nil || reflect.TypeOf(task).Kind() != reflect.Struct {
		return 0, errors.New("oasync: expected a task value struct")
	}
	o, err := opts.insert()
	if err != nil {
		return 0, err
	}
	result, err := insert(o)
	if err != nil {
		return 0, err
	}
	return result.Job.ID, nil
}
func (q *Client[TX]) Enqueue(ctx context.Context, task Task, opts Options) (int64, error) {
	return enqueue(task, opts, func(o *river.InsertOpts) (*rivertype.JobInsertResult, error) { return q.client.Insert(ctx, task, o) })
}
func (q *Client[TX]) EnqueueTx(ctx context.Context, tx TX, task Task, opts Options) (int64, error) {
	return enqueue(task, opts, func(o *river.InsertOpts) (*rivertype.JobInsertResult, error) {
		return q.client.InsertTx(ctx, tx, task, o)
	})
}

// EnqueueChildTx uses the current worker's client to avoid a circular dependency.
func EnqueueChildTx[TX any](ctx context.Context, tx TX, task Task, opts Options) (int64, error) {
	c, err := river.ClientFromContextSafely[TX](ctx)
	if err != nil {
		return 0, err
	}
	return enqueue(task, opts, func(o *river.InsertOpts) (*rivertype.JobInsertResult, error) { return c.InsertTx(ctx, tx, task, o) })
}

// Observe subscribes to local worker outcomes. Call the returned function on shutdown.
func (q *Client[TX]) Observe(record func(string)) func() {
	if !q.consume || record == nil {
		return func() {}
	}
	events, cancel := q.client.Subscribe(river.EventKindJobCancelled, river.EventKindJobCompleted, river.EventKindJobFailed, river.EventKindJobSnoozed)
	go func() {
		for e := range events {
			record(string(e.Kind))
		}
	}()
	return cancel
}
