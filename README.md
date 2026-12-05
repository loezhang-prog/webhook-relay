# Webhook Relay

用 Go 和 PostgreSQL 实现的 Webhook 投递服务。调用方提交事件，后台 Worker 将事件发送到配置好的 HTTP(S) 接收地址。仓库包含一个会在首次处理成功后故意延迟响应的演示接收方。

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
curl -fsS "http://127.0.0.1:8081/receipts/$id"
```

投递状态应为 `delivered`，`attempts` 为 `2`。演示接收方返回 `{"effects":1,"requests":2}`。第一次请求已写入处理回执，发送方等了 2 秒后超时，随后使用同一个事件 ID 重试。接收方用数据库唯一约束保证只创建一条回执。

## API

| 请求 | 行为 |
| --- | --- |
| `POST /events` | 接收 `id`、`type`、`data`，提交后返回 `202 Accepted` 和状态查询地址。重复提交同一个事件仍返回 `202`。同 ID 不同内容返回 `409`。 |
| `GET /events/{id}` | 查询状态、已领取的次数和最近一次失败原因。状态依次可能为 `pending`、`sending`、`delivered` 或 `failed`。 |

两个接口都使用 `Authorization: Bearer <API_TOKEN>`。事件 ID 支持 1–100 个字母、数字、下划线或连字符，区分大小写。请求体上限为 64 KiB。投递请求携带 `X-Webhook-Event-ID` 和 `X-Webhook-Signature`。签名格式为 `sha256=<hex>`，覆盖原始请求体。接收方校验签名，然后在业务事务中按事件 ID 去重。

## 投递语义

- API 在同一 PostgreSQL 事务中写入事件和投递任务。
- Worker 用 `FOR UPDATE SKIP LOCKED` 领取任务，提交后再发 HTTP 请求。租约为 15 秒，Worker 中途退出时，其他 Worker 可在租约过期后重新领取。每次领取递增尝试次数，过期的 Worker 无法覆写新尝试的状态。
- 网络错误、超时、HTTP 408、429 和 5xx 会重试，间隔依次为 1、2、4、8 秒，最多尝试 5 次。2xx 视为成功，其余响应立即失败。客户端禁止跟随重定向。
- 投递可能重复，有限重试也可能在接收方始终不可用时耗尽。对接收方而言，业务是否已生效由其自身的事务和幂等策略决定。

## 开发

需要 Go 1.25 或更新版本。空的 PostgreSQL 数据库可用 `schema.sql` 初始化。Compose 会自动初始化新建的数据卷。

```sh
go test ./...
TEST_DATABASE_URL='postgres://webhook:password@localhost:5432/webhook?sslmode=disable' go test -count=1 ./...
```

集成测试为每个用例创建临时 schema，需要数据库用户有创建 schema 的权限。省略 `TEST_DATABASE_URL` 时仅运行单元测试。

直接运行可用 `go run . serve` 或 `go run . demo`。两种模式都需设置 `DATABASE_URL` 和 `WEBHOOK_SECRET`，投递服务还需设置 `API_TOKEN` 和 `WEBHOOK_URL`。可以用 `LISTEN_ADDR` 设置监听地址，默认是 `127.0.0.1:8080`。Compose 配置中的密码和密钥用于本地演示。
