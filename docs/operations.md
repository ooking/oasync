# 部署和升级

## 选择连接方式

| 构造器 | 事务类型 | 消费方式 |
| --- | --- | --- |
| oasync.PGX(pool) | pgx.Tx | PostgreSQL LISTEN/NOTIFY，需要会话级连接 |
| oasync.SQL(db) | *sql.Tx | 轮询，适用于 database/sql |

每个应用使用自己的业务数据库。不同应用不要共用同一组队列表。每个进程按各队列的并发数之和评估连接池和外部服务容量，给 API 和调度保留连接。单实例可在 API 中一起启动 Worker。独立部署时，API 的 Queues 保持为空，Worker 指定消费队列。未指定的队列不会被该实例消费。

## 安装和升级

1. 确认目标数据库、schema、权限和备份。使用单个迁移进程调用 `oasync.PGX(pool).Migrate(ctx)` 或 `oasync.SQL(db).Migrate(ctx)`。也可在源码目录设置 DATABASE_URL 后运行 `go run ./cmd/oasync-migrate`。
2. 迁移只执行 River 自带的待应用版本。已有兼容的 river_job 和 river_migration 会继续使用，无需复制历史任务。运行进程不自动迁移。应用可以单独管理迁移角色和运行角色。
3. 先升级能读取新旧任务参数的 Worker，再部署提交新任务的 API。保持旧 Kind 的消费者，直到旧任务及其重试全部处理完毕。任务名称相同但参数不兼容时应引入新 Kind。
4. 检查任务状态、积压和错误。回滚前确认旧程序能读当前表结构和待执行任务，必要时先暂停新任务生产。回滚二进制不会撤销数据库迁移。

库按 Git 标签发布。应用固定所需版本，升级时运行 `go get github.com/ooking/oasync@v0.1.0`（替换为目标版本）和 `go mod tidy`，再构建部署。不要将本机 replace 或 go.work 提交到消费项目。v0 阶段升级前请检查变更记录。
