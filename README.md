# oasync

[![Go](https://github.com/ooking/oasync/actions/workflows/ci.yml/badge.svg)](https://github.com/ooking/oasync/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/ooking/oasync.svg)](https://pkg.go.dev/github.com/ooking/oasync)

Go 异步任务库，基于 PostgreSQL 和 [River](https://github.com/riverqueue/river)。应用复用已有连接池，可以把任务和业务数据写入同一事务。任务按 Go 类型注册，生产者和 Worker 可以分别部署。

- 支持 pgx/v5 和 database/sql，保留各自的事务类型。
- 支持延迟执行、周期调度、按队列设置并发、重试、超时和入队去重。
- 提供游标分页、详情、统计、取消、重试、执行中间件和本地事件订阅。
- 应用负责连接池、鉴权、任务参数和幂等策略。库不读取环境变量，只有示例和命令行工具读取连接配置。

## 快速开始

需要 Go 1.25+ 和 PostgreSQL。请在独立开发库里试运行。将连接地址注入环境变量 `DATABASE_URL`，迁移账号需要目标 schema 的建表权限。

```sh
go get github.com/ooking/oasync@v0.1.0
go run github.com/ooking/oasync/cmd/oasync-migrate@v0.1.0
go run github.com/ooking/oasync/examples/basic@v0.1.0
```

示例会启动一个只消费 `example` 队列的 Worker，提交一条问候任务，打印 `Hello, World!` 后等待 Worker 退出。参见[完整代码](examples/basic/main.go)。

## 在服务中注册任务

```go
type Export struct {
    ReportID int64 `json:"reportId"`
}

func (Export) Kind() string { return "reports.export" }

func newQueue(pool *pgxpool.Pool, export func(context.Context, int64) error) (*oasync.Client[pgx.Tx], error) {
    r := oasync.NewRegistry()
    err := oasync.Register(r, func(ctx context.Context, job *oasync.Execution[Export]) error {
        return export(ctx, job.Args.ReportID)
    }, 2*time.Minute)
    if err != nil {
        return nil, err
    }
    return oasync.New(oasync.PGX(pool), oasync.Config{
        Queues: map[string]int{"reports": 2},
    }, r)
}
```

启动时调用 `q.Start(ctx)`。退出时先停止接收请求，再以新的超时上下文调用 `q.Stop(drainCtx)`，最后关闭连接池。生产者只需依赖 `oasync.Producer`。

```go
id, err := q.Enqueue(ctx, Export{ReportID: 42}, oasync.Options{
    Queue: "reports", MaxAttempts: 3, Delay: time.Minute,
})
```

需要仅入队的 API 进程时，传入空的 `Config{}`。传入相同注册表可在入队时检查任务名称。传入 nil 注册表则由调用方确保有对应的消费者。

## 进一步阅读

- [事务、调度与任务管理](docs/usage.md)
- [部署、迁移与版本升级](docs/operations.md)
- [版本记录](CHANGELOG.md)

## 测试

`go test ./...` 默认跳过数据库用例。可设置 `OASYNC_TEST_URL` 指向允许创建 schema 的测试数据库，再运行 `go test -count=1 ./...`。两个驱动各创建一个随机 schema，结束后删除各自创建的 schema。测试不会读取 `DATABASE_URL`。
