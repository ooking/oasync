package oasync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/riverqueue/river/rivertype"
)

var ErrNotFound = errors.New("oasync: job not found")

// Admin provides a transport-independent interface. The application authorizes requests.
type Admin interface {
	List(context.Context, Filter) ([]Job, error)
	Get(context.Context, int64) (Job, error)
	Stats(context.Context) (map[string]int64, error)
	Act(context.Context, int64, string) error
}

type Filter struct {
	State, Kind, Queue string
	Before             int64
	Limit              int
}

// Job exposes args and the full error history only on detail requests.
type Job struct {
	ID          int64           `json:"id,string"`
	Kind        string          `json:"kind"`
	Queue       string          `json:"queue"`
	State       string          `json:"state"`
	Attempt     int             `json:"attempt"`
	MaxAttempts int             `json:"maxAttempts"`
	CreatedAt   time.Time       `json:"createdAt"`
	ScheduledAt time.Time       `json:"scheduledAt"`
	FinalizedAt *time.Time      `json:"finalizedAt"`
	Duration    *float64        `json:"duration"`
	Error       string          `json:"error"`
	Args        json.RawMessage `json:"args,omitempty"`
	Errors      json.RawMessage `json:"errors,omitempty"`
}

const columns = `id,kind,queue,state::text,attempt,max_attempts,created_at,scheduled_at,finalized_at,
 EXTRACT(EPOCH FROM (coalesce(finalized_at,now()) - attempted_at))::float8,
 coalesce(errors[array_length(errors,1)]->>'error','')`

func (q *Client[TX]) List(ctx context.Context, f Filter) ([]Job, error) {
	if f.Limit <= 0 {
		f.Limit = 50
	}
	if f.Limit > 200 {
		f.Limit = 200
	}
	stmt := "SELECT " + columns + " FROM river_job WHERE true"
	args := []any{}
	add := func(condition string, v any) {
		args = append(args, v)
		stmt += fmt.Sprintf(" AND %s$%d", condition, len(args))
	}
	if f.State != "" {
		add("state::text = ", f.State)
	}
	if f.Kind != "" {
		add("kind = ", f.Kind)
	}
	if f.Queue != "" {
		add("queue = ", f.Queue)
	}
	if f.Before > 0 {
		add("id < ", f.Before)
	}
	stmt += fmt.Sprintf(" ORDER BY id DESC LIMIT %d", f.Limit)
	return q.read(ctx, false, stmt, args...)
}

func (q *Client[TX]) Get(ctx context.Context, id int64) (Job, error) {
	jobs, err := q.read(ctx, true, "SELECT "+columns+", args::text,to_jsonb(errors)::text FROM river_job WHERE id=$1", id)
	if err != nil {
		return Job{}, err
	}
	if len(jobs) == 0 {
		return Job{}, ErrNotFound
	}
	return jobs[0], nil
}

func (q *Client[TX]) read(ctx context.Context, detail bool, stmt string, args ...any) ([]Job, error) {
	r, closeRows, err := q.driver.query(ctx, stmt, args...)
	if err != nil {
		return nil, err
	}
	defer closeRows()
	out := []Job{}
	for r.Next() {
		var j Job
		fields := []any{&j.ID, &j.Kind, &j.Queue, &j.State, &j.Attempt, &j.MaxAttempts, &j.CreatedAt, &j.ScheduledAt, &j.FinalizedAt, &j.Duration, &j.Error}
		var payload, history []byte
		if detail {
			fields = append(fields, &payload, &history)
		}
		if err := r.Scan(fields...); err != nil {
			return nil, err
		}
		j.Args, j.Errors = payload, history
		out = append(out, j)
	}
	return out, r.Err()
}

func (q *Client[TX]) Stats(ctx context.Context) (map[string]int64, error) {
	r, closeRows, err := q.driver.query(ctx, "SELECT state::text,count(*) FROM river_job GROUP BY state")
	if err != nil {
		return nil, err
	}
	defer closeRows()
	out := make(map[string]int64)
	for r.Next() {
		var state string
		var n int64
		if err := r.Scan(&state, &n); err != nil {
			return nil, err
		}
		out[state] = n
	}
	return out, r.Err()
}

const (
	Retry  = "retry"
	Cancel = "cancel"
)

func (q *Client[TX]) Act(ctx context.Context, id int64, action string) error {
	return q.driver.transaction(ctx, func(tx TX) error {
		_, err := q.ActTx(ctx, tx, id, action)
		return err
	})
}

// ActTx returns the affected kind so callers can update business data before commit.
func (q *Client[TX]) ActTx(ctx context.Context, tx TX, id int64, action string) (string, error) {
	var row *rivertype.JobRow
	var err error
	switch action {
	case Retry:
		row, err = q.client.JobRetryTx(ctx, tx, id)
	case Cancel:
		row, err = q.client.JobCancelTx(ctx, tx, id)
	default:
		return "", errors.New("oasync: expected retry or cancel")
	}
	if errors.Is(err, rivertype.ErrNotFound) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	return row.Kind, nil
}
