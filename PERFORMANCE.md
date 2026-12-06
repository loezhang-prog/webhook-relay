# Webhook Relay v0.2.0 性能报告

本机在包含 512 条投递的积压测试中，将 Worker 从 1 个增加到 8 个，吞吐量中位数从 **75.6 提升到 467.4 条/秒**，约 6.2 倍。积压清空 P95 从 **6.45 秒降至 1.06 秒**，单次投递 P95 约 13 毫秒。

## 复现

测试使用本机 Go 和真实 PostgreSQL。数据库用户需要创建 schema 的权限。有 Docker 时，可以按下面的 Bash 或 Git Bash 命令启动一个单独的测试库。有现成测试库时，可以直接替换连接字符串。等 PostgreSQL 就绪后运行测试。

```sh
docker run -d --rm --name relay-perf-db -p 127.0.0.1:55432:5432 \
  -e POSTGRES_USER=webhook -e POSTGRES_PASSWORD=local-bench-db \
  -e POSTGRES_DB=webhook postgres:17-alpine

export TEST_DATABASE_URL='postgres://webhook:local-bench-db@127.0.0.1:55432/webhook?sslmode=disable'
export RELAY_BENCH=1
go test -run '^TestDeliveryPerformance$' -v -count=3 -timeout=3m .
go test -run '^TestWorkerRecoveryPerformance$' -v -count=1 -timeout=45s .
```

实测环境为同一台 Windows x86-64 主机，Go 1.26.4、PostgreSQL 17.10，HTTP 接收方和数据库均通过本机回环地址访问。性能测试在启动 Worker 前写入 256 个事件，每个事件扇出到两个订阅方。测试接收方每次请求等待 10 毫秒后返回 HTTP 204。每个配置测三次，表中各列取对应指标的中位数。计时覆盖领取、HTTP 投递和结果落库，预先写入事件的时间另计。

## 吞吐量和延迟

| Worker | 吞吐量（条/秒） | 512 条完成时间（秒） | 积压清空 P95（毫秒） | 单次投递 P95（毫秒） |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 75.6 | 6.775 | 6449.6 | 13.1 |
| 4 | 278.8 | 1.836 | 1753.5 | 12.7 |
| 8 | 467.4 | 1.096 | 1056.5 | 13.2 |

积压清空 P95 从 Worker 开始处理整批积压时计时，到每条投递成功落库为止。单次投递 P95 从该条任务被领取时计时，到成功落库为止。测试核对了接收方实际收到的请求数和峰值在途请求数。这组结果代表固定接收端延迟下的单机排队场景。

## Worker 中断恢复

测试让第一个 Worker 发起投递。接收方提交业务回执后暂不返回，此时取消 Worker 上下文来模拟执行中断。替代 Worker 使用原数据库，等待租约到期后重新领取，发送相同的事件 ID。

| 指标 | 实测 |
| --- | ---: |
| 租约 | 15 秒 |
| 从中断到记录恢复成功 | 15.021 秒 |
| 接收方收到的请求 | 2 |
| 生效的业务回执 | 1 |

历史记录依次为 `lease_expired` 和 `delivered`。常规集成测试还覆盖接收方先提交回执、再连续 5 次返回 HTTP 503 的场景。手动重放后，审计订阅方共收到了 6 次请求，业务回执仍只有 1 条。
