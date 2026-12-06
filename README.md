# Webhook Relay

用 Go 和 PostgreSQL 实现的 Webhook 投递服务。一次提交会在同一个事务里保存事件，并为每个订阅方创建独立的投递任务。并发 Worker 负责投递、重试和记录每次尝试，失败后可按订阅方手动重放。

## 本地演示

先启动 Docker，再在仓库根目录执行：

```sh
docker compose up --build -d
```

在 Bash 或 Git Bash 中执行以下命令。每次生成新的事件 ID，可以反复演示：

```sh
id="evt-$(date +%s)-$RANDOM"
curl -fsS http://127.0.0.1:8080/events \
  -H 'Authorization: Bearer local-dev-token' \
  -H 'Content-Type: application/json' \
  --data "{\"id\":\"$id\",\"type\":\"order.paid\",\"data\":{\"order_id\":42}}"

sleep 5
curl -fsS "http://127.0.0.1:8080/events/$id" \
  -H 'Authorization: Bearer local-dev-token'
```

Compose 配置了两个独立订阅方。每个演示接收方第一次收到请求都会先提交业务回执。

- `default` 故意延迟响应，发送方等了 2 秒后超时并自动重试。状态为 `delivered`，第一轮共尝试 2 次。
- `audit` 第一次返回 HTTP 422，状态为 `failed`。查询历史并重放这一轮：

```sh
audit="http://127.0.0.1:8080/events/$id/deliveries/audit"
curl -fsS "$audit/attempts" -H 'Authorization: Bearer local-dev-token'
curl -fsS "$audit/replay" \
  -H 'Authorization: Bearer local-dev-token' \
  -H 'Content-Type: application/json' --data '{"round":1}'

sleep 1
curl -fsS "$audit/attempts" -H 'Authorization: Bearer local-dev-token'
curl -fsS "http://127.0.0.1:8081/receipts/$id"
curl -fsS "http://127.0.0.1:8082/receipts/$id"
```

`audit` 的历史会保留第一轮的 HTTP 422，并记录第二轮得到 HTTP 204。两个接收方都会返回 `{"effects":1,"requests":2}`。相同的事件 ID 贯穿自动重试和手动重放，接收方在各自的业务事务中用唯一约束去重。

## API

| 请求 | 行为 |
| --- | --- |
| `POST /events` | 接收 `id`、`type`、`data`，提交后返回 `202 Accepted` 和状态查询地址。重复提交同一个事件仍返回 `202`。同 ID 不同内容返回 `409`。 |
| `GET /events/{id}` | 查询总体状态和 `deliveries`。每项包含订阅方、轮次、该轮尝试次数和最近一次失败原因。顶层 `attempts` 汇总各订阅方当前轮次的次数。 |
| `GET /events/{id}/deliveries/{subscriber}/attempts` | 返回所有轮次的尝试记录，按轮次和次数排序。记录包含开始时间、结束时间、结果、收到的 HTTP 状态码和错误。 |
| `POST /events/{id}/deliveries/{subscriber}/replay` | 用 `{"round":1}` 指定要重放的失败轮次。返回 `202` 和新轮次。旧轮次或当前状态还未失败时返回 `409`。 |

所有接口都使用 `Authorization: Bearer <API_TOKEN>`。事件 ID 和订阅方 ID 支持 1–100 个 ASCII 字母、数字、下划线或连字符，区分大小写。请求体上限为 64 KiB。投递请求携带 `X-Webhook-Event-ID`、`X-Webhook-Subscriber` 和 `X-Webhook-Signature`。签名格式为 `sha256=<hex>`，使用对应订阅方的密钥计算原始请求体的 HMAC-SHA256。接收方校验签名，然后在业务事务中按事件 ID 去重。

总体状态的优先级为 `sending`、`pending`、`failed`、`delivered`。只有所有订阅方都成功时才返回 `delivered`。

## 投递语义

- 事件首次提交时确定订阅方集合。重复提交同一事件沿用这组投递任务。发送时按订阅方 ID 读取当前进程配置的地址和密钥。
- 并发 Worker 用 `FOR UPDATE SKIP LOCKED` 领取任务，同时记录尝试开始。领取事务提交后才发 HTTP 请求。Worker 中途退出时，其他 Worker 会在 15 秒租约到期后接管，并把旧尝试记为 `lease_expired`。轮次和尝试号共同防止过期 Worker 覆盖新状态。
- 网络错误、超时、HTTP 408、429 和 5xx 会重试，间隔依次为 1、2、4、8 秒，最多尝试 5 次。2xx 视为成功，其余响应立即失败。客户端禁止跟随重定向。
- 重放只针对指定的失败投递，分配新轮次及独立的重试额度。历史保留，事件 ID 和事件内容沿用首次提交。重放请求带旧轮次，因此并发提交只会成功一次。
- 投递可能重复，有限重试也可能在接收方始终不可用时耗尽。对接收方而言，业务是否已生效由其自身的事务和幂等策略决定。

## 开发

需要 Go 1.25 或更新版本，以及 PostgreSQL。运行 `go run . serve` 或 `go run . demo` 时程序会自动初始化数据库并执行迁移。

```sh
go test ./...
TEST_DATABASE_URL='postgres://webhook:password@localhost:5432/webhook?sslmode=disable' go test -count=1 ./...
```

集成测试为每个用例创建临时 schema，需要数据库用户有创建 schema 的权限。省略 `TEST_DATABASE_URL` 时仅运行单元测试。

- 两种模式都需要 `DATABASE_URL`。可用 `LISTEN_ADDR` 设置监听地址，默认是 `127.0.0.1:8080`。
- 投递服务需要 `API_TOKEN`。用 `WEBHOOK_SUBSCRIBERS` 配置 JSON 对象，例如 `{"audit":{"url":"https://example.org/hooks","secret":"your-key"}}`。也可以沿用 `WEBHOOK_URL` 和 `WEBHOOK_SECRET`，服务会使用 `default` 订阅方。配置由部署方管理。多个实例应使用相同配置，存在待处理投递时应保留对应的订阅方 ID。
- `WORKER_COUNT` 控制每个进程的 Worker 数量，默认 4，支持 1–64。演示接收方需要 `WEBHOOK_SECRET`，可用 `DEMO_SUBSCRIBER` 指定隔离回执的订阅方 ID。Compose 配置中的密码和密钥用于本地演示。

### 从 v0.1.0 升级

停止旧的服务和 Worker 后，保留原 PostgreSQL 数据并启动新版本。迁移会把现有投递和演示回执归入 `default`，保留状态与次数。旧版本没有持久化逐次尝试的结果，历史接口从升级后开始记录新尝试，并会记录升级时尚未结束的租约。

压测命令、指标定义和实测数据见 [性能报告](PERFORMANCE.md)。
