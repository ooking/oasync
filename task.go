package oasync

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver"
)

// Task must be a JSON-serializable value struct with a stable, constant Kind.
type Task interface{ Kind() string }

// Options controls one insertion. Zero values use River defaults.
type Options struct {
	Queue       string
	MaxAttempts int
	Priority    int
	Delay       time.Duration
	ScheduledAt time.Time
	UniqueFor   time.Duration
	Tags        []string
	Metadata    json.RawMessage
}

func (o Options) insert() (*river.InsertOpts, error) {
	if o.MaxAttempts < 0 || o.MaxAttempts > 32767 || o.Priority < 0 || o.Priority > 4 ||
		o.Delay < 0 || (o.Delay > 0 && !o.ScheduledAt.IsZero()) ||
		(o.UniqueFor != 0 && o.UniqueFor < time.Second) {
		return nil, errors.New("oasync: invalid attempts, priority, schedule or uniqueness window")
	}
	if len(o.Metadata) > 0 {
		var obj map[string]json.RawMessage
		if json.Unmarshal(o.Metadata, &obj) != nil || obj == nil {
			return nil, errors.New("oasync: metadata must be a JSON object")
		}
	}
	opts := &river.InsertOpts{Queue: o.Queue, MaxAttempts: o.MaxAttempts, Priority: o.Priority, ScheduledAt: o.ScheduledAt, Tags: o.Tags, Metadata: o.Metadata}
	if o.Delay > 0 {
		opts.ScheduledAt = time.Now().Add(o.Delay)
	}
	if o.UniqueFor > 0 {
		opts.UniqueOpts = river.UniqueOpts{ByArgs: true, ByQueue: true, ByPeriod: o.UniqueFor}
	}
	return opts, nil
}

// Execution is a single attempt. Treat Args and Metadata as read-only.
type Execution[T Task] struct {
	ID        int64
	Queue     string
	Attempt   int
	CreatedAt time.Time
	Metadata  json.RawMessage
	Args      T
	job       *river.Job[T]
}

// CompleteTx atomically records completion with business changes. Return the
// transaction error from the handler so a rollback never reports success.
func CompleteTx[TX any, T Task](ctx context.Context, tx TX, run *Execution[T]) error {
	if run == nil || run.job == nil {
		return errors.New("oasync: missing active execution")
	}
	if _, err := river.ClientFromContextSafely[TX](ctx); err != nil {
		return err
	}
	_, err := river.JobCompleteTx[riverdriver.Driver[TX]](ctx, tx, run.job)
	return err
}

// Permanent cancels a job without another attempt.
func Permanent(err error) error { return river.JobCancel(err) }

// Snooze defers a job without spending its retry budget.
func Snooze(delay time.Duration) error { return river.JobSnooze(delay) }

type worker[T Task] struct {
	river.WorkerDefaults[T]
	handle  func(context.Context, *Execution[T]) error
	timeout time.Duration
}

func (w worker[T]) Timeout(*river.Job[T]) time.Duration { return w.timeout }
func (w worker[T]) Work(ctx context.Context, j *river.Job[T]) error {
	return w.handle(ctx, &Execution[T]{ID: j.ID, Queue: j.Queue, Attempt: j.Attempt, CreatedAt: j.CreatedAt, Metadata: j.Metadata, Args: j.Args, job: j})
}

// Registry is assembled on one goroutine before New and frozen afterwards.
type Registry struct {
	kinds    map[string]reflect.Type
	workers  *river.Workers
	periodic []*river.PeriodicJob
	frozen   bool
}

func NewRegistry() *Registry {
	return &Registry{kinds: make(map[string]reflect.Type), workers: river.NewWorkers()}
}

// Register installs one handler per kind. A zero timeout inherits Config.Timeout.
func Register[T Task](r *Registry, handler func(context.Context, *Execution[T]) error, timeout time.Duration) error {
	var task T
	if r == nil || r.workers == nil || r.frozen || handler == nil || timeout < 0 || reflect.TypeFor[T]().Kind() != reflect.Struct || strings.TrimSpace(task.Kind()) == "" {
		return errors.New("oasync: invalid registration or frozen registry")
	}
	if err := river.AddWorkerSafely(r.workers, worker[T]{handle: handler, timeout: timeout}); err != nil {
		return err
	}
	r.kinds[task.Kind()] = reflect.TypeFor[T]()
	return nil
}

// Every schedules an immutable task value. The first run is after the interval.
func (r *Registry) Every(interval time.Duration, task Task, opts Options) error {
	if r == nil || r.frozen || r.workers == nil || interval <= 0 || task == nil || reflect.TypeOf(task).Kind() != reflect.Struct || opts.Delay != 0 || !opts.ScheduledAt.IsZero() {
		return errors.New("oasync: invalid periodic task or frozen registry")
	}
	if r.kinds[task.Kind()] != reflect.TypeOf(task) {
		return errors.New("oasync: register the periodic handler first")
	}
	insert, err := opts.insert()
	if err != nil {
		return err
	}
	r.periodic = append(r.periodic, river.NewPeriodicJob(river.PeriodicInterval(interval), func() (river.JobArgs, *river.InsertOpts) {
		copy := *insert
		return task, &copy
	}, nil))
	return nil
}
