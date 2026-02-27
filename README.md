# go-bolt

基于 Redis 的高性能延迟队列服务，使用 Go 实现。灵感来源于 [camellia-delay-queue](https://github.com/netease-im/camellia)，提供消息延迟投递、自动重试、长轮询消费和多租户隔离等核心能力。

## 特性

- **延迟投递** — 支持任意毫秒级延迟，消息到达触发时间后自动转为可消费状态
- **自动重试** — 消费超时自动回队，支持可配置的最大重试次数
- **消息去重** — 基于 `msgId` 的幂等发送，重复投递自动识别
- **长轮询** — 基于 Redis Pub/Sub + Go channel 的高效长轮询消费模式
- **多租户隔离** — 通过 namespace 实现数据隔离
- **Redis Cluster 友好** — 关键队列键使用 hash tag 保证同 topic 数据落在同一 slot
- **分布式锁** — 调度任务使用 Redis 分布式锁，支持多实例水平扩展
- **监控** — 内置 per-topic 计数器与延迟分布统计，HTTP 接口可查询

## 快速开始

### 前置依赖

- Go 1.25+
- Redis 6.0+

### 构建 & 运行

```bash
# 克隆项目
git clone https://github.com/rockcookies/go-bolt.git
cd go-bolt

# 构建
go build -o go-bolt .

# 运行（默认连接 127.0.0.1:6379，监听 :8080）
./go-bolt
```

### 环境变量

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `REDIS_ADDR` | `127.0.0.1:6379` | Redis 地址 |
| `REDIS_PASSWORD` | _(空)_ | Redis 密码 |
| `LISTEN_ADDR` | `:8080` | HTTP 监听地址 |

## API 接口

所有接口基础路径为 `/camellia/delayQueue`，请求格式为 `application/x-www-form-urlencoded`。

### 发送消息

```
POST /camellia/delayQueue/sendMsg
```

| 参数 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `topic` | string | 是 | 主题名称 |
| `msg` | string | 是 | 消息内容 |
| `msgId` | string | 否 | 消息 ID（不传则自动生成 UUID） |
| `delayMillis` | int64 | 否 | 延迟毫秒数（0 = 立即可消费） |
| `ttlMillis` | int64 | 否 | 消息 TTL（默认 3600000ms = 1 小时） |
| `maxRetry` | int | 否 | 最大重试次数（默认 10） |

**响应示例：**

```json
{
  "code": 200,
  "delayMsg": {
    "topic": "order",
    "msgId": "abc123",
    "msg": "payload",
    "produceTime": 1740700000000,
    "triggerTime": 1740700005000,
    "expireTime": 1740703605000,
    "maxRetry": 10,
    "retry": 0,
    "status": 1
  }
}
```

### 拉取消息

```
POST /camellia/delayQueue/pullMsg
```

| 参数 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `topic` | string | 是 | 主题名称 |
| `batch` | int | 否 | 批量拉取数量（默认 1） |
| `ackTimeoutMillis` | int64 | 否 | ACK 超时毫秒数（默认 30000） |

### 长轮询消费

```
POST /camellia/delayQueue/longPollingMsg
```

| 参数 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `topic` | string | 是 | 主题名称 |
| `batch` | int | 否 | 批量拉取数量（默认 1） |
| `ackTimeoutMillis` | int64 | 否 | ACK 超时毫秒数 |
| `longPollingTimeoutMillis` | int64 | 否 | 长轮询超时毫秒数（默认 10000） |

### 确认消息

```
POST /camellia/delayQueue/ackMsg
```

| 参数 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `topic` | string | 是 | 主题名称 |
| `msgId` | string | 是 | 消息 ID |
| `ack` | string | 是 | `true` = 确认消费成功；`false` = 否定确认，消息回队重试 |

### 删除消息

```
POST /camellia/delayQueue/deleteMsg
```

| 参数 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `topic` | string | 是 | 主题名称 |
| `msgId` | string | 是 | 消息 ID |
| `release` | string | 否 | `true` = 从 Redis 彻底删除；`false` = 软删除（标记状态） |

### 查询消息

```
POST /camellia/delayQueue/getMsg
```

| 参数 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `topic` | string | 是 | 主题名称 |
| `msgId` | string | 是 | 消息 ID |

### 监控数据

```
GET /camellia/delayQueue/getMonitorData
GET /camellia/delayQueue/getTopicInfo?topic=xxx
GET /camellia/delayQueue/getTopicInfoList
```

## 消息状态

| 值 | 状态 | 说明 |
|----|------|------|
| 1 | `WAITING` | 等待触发时间到达 |
| 2 | `READY` | 已就绪，等待消费 |
| 3 | `CONSUMING` | 消费中，等待 ACK |
| 4 | `CONSUME_OK` | 消费成功（终态） |
| 5 | `EXPIRE` | 未被消费即已过期（终态） |
| 6 | `RETRY_EXHAUST` | 重试次数耗尽（终态） |
| 7 | `DELETE` | 已删除（终态） |

## 配置项

通过 `config.DefaultConfig()` 提供默认值，可按需调整：

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `Namespace` | `default` | Redis key 命名空间 |
| `TTLMillis` | `3600000` | 消息默认 TTL（1 小时） |
| `MaxRetry` | `10` | 默认最大重试次数 |
| `EndLifeMsgExpireMillis` | `300000` | 终态消息在 Redis 中的保留时间（5 分钟） |
| `AckTimeoutMillis` | `30000` | 默认 ACK 超时（30 秒） |
| `MsgScheduleMillis` | `100` | 消息调度轮询间隔 |
| `CheckTriggerBatchSize` | `100` | 每次调度检查的批处理大小 |
| `TopicScheduleSeconds` | `600` | Topic 活跃度检查间隔 |
| `TopicActiveTagTimeoutMillis` | `1800000` | Topic 不活跃阈值（30 分钟） |
| `MonitorIntervalSeconds` | `60` | 监控数据快照间隔 |
| `LongPollingTimeoutMillis` | `10000` | 长轮询默认超时 |
| `LongPollingTaskQueueSize` | `100000` | 每 topic 长轮询任务队列容量 |
| `ScheduleWorkers` | `NumCPU * 4` | 调度器并发 worker 数 |

## 项目结构

```
go-bolt/
├── main.go              # 程序入口，启动 HTTP 服务
├── config/              # 配置定义与默认值
├── handler/             # HTTP 路由与请求处理
├── model/               # 数据模型（消息、请求、响应、状态码）
├── monitor/             # 监控统计（计数器、延迟分布）
├── pkg/lock/            # Redis 分布式锁
├── server/              # 核心引擎
│   ├── server.go        # 消息收发、ACK、删除等核心逻辑
│   ├── scheduler.go     # 后台调度（触发、超时、过期、活跃检查）
│   ├── longpolling.go   # 长轮询执行器
│   ├── keys.go          # Redis key 生成规则
│   └── scripts.go       # Lua 脚本（原子操作）
├── testutil/            # 测试工具
└── integration_test.go  # 集成测试
```

更详细的架构说明见 [docs/architecture.md](docs/architecture.md)。

## 测试

```bash
# 运行所有测试（使用 miniredis 内存模拟，无需真实 Redis）
go test ./...
```

## License

MIT
