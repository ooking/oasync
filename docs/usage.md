# 任务开发

## 事务边界

在同一数据库、同一连接事务里使用业务写入和入队。pgx 示例中的 q 由 `oasync.PGX(pool)` 创建。

```go
return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
    if err := saveReport(ctx, tx, report); err != nil {
        return err
    }
    _, err := q.EnqueueTx(ctx, tx, Export{ReportID: report.ID}, oasync.Options{Queue: "reports"})
    return err
})
```

使用 database/sql 时以 `oasync.SQL(db)` 创建驱动，用 `db.BeginTx` 返回的 `*sql.Tx` 调用同样的接口。处理每个错误，失败回滚，成功返回 Commit 的结果。使用 GORM 时从根连接获取 `db.DB()` 初始化驱动，在 GORM 的 Transaction 回调中确认 `tx.Statement.ConnPool` 实现为 `*sql.Tx`。若启用预编译包装或其他连接代理导致断言失败，应返回错误，避免在事务外另行入队。

## 多阶段任务

在处理函数里可以通过执行上下文使用当前 Worker 的客户端。以下事务会一起提交业务变更、后续任务和当前任务的完成标记。只有在需要原子完成时才调用 CompleteTx，普通处理函数直接返回 nil 即可。

```go
return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
    if err := markReady(ctx, tx, job.Args.ReportID); err != nil {
        return err
    }
    if _, err := oasync.EnqueueChildTx(ctx, tx, Notify{ReportID: job.Args.ReportID}, oasync.Options{}); err != nil {
        return err
    }
    return oasync.CompleteTx(ctx, tx, job)
})
```

使用处理函数收到的 ctx 和 job，保留上下文中的客户端。Notify 也需要注册，在示例中由 default 队列消费。事务失败必须将错误返回给 Worker。

## 入队和调度

任务参数使用可 JSON 序列化的值结构体。Kind 是稳定常量，不依赖字段内容。先注册处理函数，再调用 Every，最后调用 New 冻结注册表。配置阶段使用单一 goroutine。

```go
err := r.Every(time.Hour, Cleanup{}, oasync.Options{Queue: "maintenance", MaxAttempts: 3})
```

首次执行在一个周期之后。周期调度由运行中的 Worker 管理，停机期间错过的周期不会自动补跑。多副本应保持周期任务配置一致。

| 参数 | 含义 |
| --- | --- |
| Queue | 省略时使用 default，确保有 Worker 消费该队列 |
| MaxAttempts | 含首次执行，0 继承引擎默认值 |
| Priority | 1 最高，4 最低，0 使用默认值 |
| Delay / ScheduledAt | 相对延迟和绝对时间二选一，任务可能晚于指定时间执行 |
| UniqueFor | 至少 1 秒，按任务名称、参数和队列在固定时间窗口内去重，受 River 状态规则影响 |
| Metadata / Tags | JSON 对象和标签，用于业务关联，避免写入秘密或个人信息 |

普通错误触发退避重试。永久失败返回 `oasync.Permanent(err)`，需要延后执行时返回 `oasync.Snooze(time.Minute)`。超时通过 ctx 传递，处理函数应将其传给数据库和外部调用。任务可能重复执行，外部副作用需要幂等键或业务唯一约束。入队去重无法代替业务幂等。

## 管理端与监控

将客户端作为 `oasync.Admin` 注入已鉴权的管理接口。List 按 ID 倒序，下一页传上一页最后一条 ID 到 Before。默认 50 条，最多 200 条。Get 返回原始参数和错误历史，找不到时返回 ErrNotFound。列表也包含最后一次错误，输出前按业务规则脱敏。

Act 接受 oasync.Retry 或 oasync.Cancel。若需同步业务状态，在自有事务内调用 `kind, err := q.ActTx(ctx, tx, id, action)`，根据 kind 更新业务数据后再提交。运行中的取消依赖处理函数响应 ctx，外部副作用不会自动撤销。

Stats 对任务表分组计数，建议低频查询。Observe 仅订阅当前进程的执行事件，记录函数应快速返回，关闭时调用返回的取消函数。Config.Middleware 用于在执行上下文注入日志字段或测量耗时，调用 next(ctx) 并返回它的错误。测试生产者可使用 asynctest.ProducerFunc 捕获参数。
