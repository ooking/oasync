// Package asynctest supplies a producer function adapter for tests without a database.
package asynctest

import (
	"context"
	"github.com/ooking/oasync"
)

type ProducerFunc func(context.Context, oasync.Task, oasync.Options) (int64, error)

func (f ProducerFunc) Enqueue(ctx context.Context, t oasync.Task, o oasync.Options) (int64, error) {
	return f(ctx, t, o)
}
