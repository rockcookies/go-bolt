# Go-Bolt 架构设计文档

## 概述

Go-Bolt 是一个基于 Redis 的分布式延迟队列服务。它通过 Redis 的有序集合（ZSET）、列表（LIST）和 Pub/Sub 机制，实现了消息的延迟投递、可靠消费和自动重试。

## 核心设计

### 消息生命周期

每条延迟消息的完整生命周期如下：

```
                          ┌──────────────────────────┐
                          │       SendMsg            │
                          └─────────┬────────────────┘
                                    │
                        ┌───────────▼───────────┐
                        │ delay > 100ms ?       │
                        └───┬───────────────┬───┘
                          Yes               No
                            │                │
                   ┌────────▼──────┐  ┌──────▼────────┐
                   │  WAITING (1)  │  │   READY (2)   │
                   │ Waiting ZSET  │  │  Ready LIST   │
                   └────────┬──────┘  └──────┬────────┘
                            │                │
                   CheckTrigger              │
                   (到达触发时间)              │
                            │                │
                            └───────┬────────┘
                                    │
                            ┌───────▼────────┐
                            │  PullMsg       │
                            │  Ready → Ack   │
                            └───────┬────────┘
                                    │
                           ┌────────▼─────────┐
                           │  CONSUMING (3)   │
                           │   Ack ZSET       │
                           └──┬────────────┬──┘
                              │            │
                          Ack=true     Ack=false
                              │            │
                    ┌─────────▼──┐   ┌─────▼──────────┐
                    │CONSUME_OK  │   │ 回到 READY 队列 │
                    │  (4) 终态  │   │   重试计数 +1   │
                    └────────────┘   └────────────────┘
                                           │
                                  retry >= maxRetry ?
                                     │          │
                                    Yes         No
                                     │          │
                           ┌─────────▼──┐       │
                           │RETRY_EXHAUST│      │
                           │  (6) 终态   │  (回队继续)
                           └────────────┘

               其他终态：
               ┌──────────────┐    ┌──────────────┐
               │ EXPIRE (5)   │    │ DELETE (7)   │
               │ 超时未消费   │    │ 主动删除     │
               └──────────────┘    └──────────────┘
```

### 三队列模型

系统围绕每个 topic 维护三个 Redis 数据结构：

| 数据结构 | Redis 类型 | 用途 | Score / 排序依据 |
|----------|-----------|------|------------------|
| **Waiting Queue** | ZSET | 存放尚未到达触发时间的消息 | `triggerTime`（毫秒时间戳） |
| **Ready Queue** | LIST | 存放已就绪、等待消费的消息 | FIFO 顺序 |
| **Ack Queue** | ZSET | 存放已被拉取但尚未确认的消息 | `ackDeadline`（毫秒时间戳） |

消息体本身以 JSON 格式存储在独立的 Redis STRING key 中，队列中仅保存 `msgId` 引用。

## 模块详解

### 1. Server（核心引擎）

**文件：** `server/server.go`

Server 是延迟队列的核心，封装了所有消息操作：

- **SendMsg** — 发送消息。根据延迟时间决定写入 Waiting Queue 还是 Ready Queue。内置基于 `SET NX` 的消息去重机制。
- **PullMsg** — 拉取消息。通过 Lua 脚本原子地将消息从 Ready Queue 弹出并写入 Ack Queue，保证不丢不重。
- **AckMsg** — 确认消息。正向确认标记为 `CONSUME_OK`，否定确认将消息回队重试。
- **DeleteMsg** — 删除消息。支持软删除（标记状态）和硬删除（从 Redis 彻底移除）。
- **GetMsg** — 查询消息当前状态。

**消息去重策略：**
1. 首次发送使用 `SET NX`（不存在才写入）
2. 若 key 已存在，检查现有消息状态：
   - 已终态 → 覆盖写入（允许重发）
   - 仍存活 → 返回现有消息（去重）

**Ready 事件聚合：**

为减少 Redis Pub/Sub 频率，Server 维护一个内存 buffer，每 100ms 批量发布一次 ready 事件通知。

### 2. Scheduler（后台调度器）

**文件：** `server/scheduler.go`

Scheduler 驱动消息在队列间流转的定时任务，每个任务通过 Redis 分布式锁保证在多实例部署时只有一个实例执行：

| 任务 | 间隔 | 说明 |
|------|------|------|
| **CheckTriggerMsg** | `MsgScheduleMillis` (100ms) | 扫描 Waiting Queue，将到达触发时间的消息原子移动到 Ready Queue |
| **CheckTimeoutMsg** | `MsgScheduleMillis` (100ms) | 扫描 Ack Queue，将超过 ACK 截止时间的消息回队重试 |
| **CheckExpireMsg** | `MsgScheduleMillis` (100ms) | 扫描 Ready Queue，清理已过期或终态的消息 |
| **CheckActive** | `TopicScheduleSeconds` (600s) | 检查 topic 活跃度，对不活跃 topic 执行两阶段淘汰 |

**Worker Pool：**

调度器使用一个带容量限制的 worker pool（默认 `NumCPU * 4`）来并发执行任务。当 pool 满时，跳过当前轮次（背压策略）。

**Topic 两阶段淘汰：**

```
活跃 topic (topics ZSET)
  │
  ├─ isActive() = true → 保持
  │
  └─ isActive() = false
       │
       ├─ 首次不活跃 → 移至 topics_tmp ZSET，设置 inactive tag
       │
       └─ 二次不活跃 → 从 topics_tmp 移除，彻底清理
```

### 3. LongPollingExecutor（长轮询执行器）

**文件：** `server/longpolling.go`

长轮询消费模式的实现，避免客户端频繁轮询：

1. **首先尝试即时拉取**，如果有消息则立即返回
2. **无消息则阻塞等待**，创建 `LongPollingTask` 放入 per-topic channel
3. **Redis Pub/Sub 通知** → 收到 ready 事件后，从 channel 取出等待的 task 并尝试拉取
4. **超时返回空** → 超过 `longPollingTimeoutMillis` 后返回空响应

```
客户端 HTTP 请求 ──→ LongPollingMsg()
                         │
                    ┌────▼────┐
                    │ PullMsg │
                    └──┬──────┘
                       │
                  有消息？
                  Yes ──→ 直接返回
                  No  ──→ 创建 Task 放入 Channel
                               │
                          ┌────▼─────────┐
                          │    等待       │
                          │  - PubSub    │
                          │  - timeout   │
                          └──┬───────┬───┘
                             │       │
                         PubSub通知  超时
                             │       │
                        PullMsg   返回空
                             │
                          返回消息
```

### 4. Handler（HTTP 层）

**文件：** `handler/handler.go`

基于 Go 1.22+ `http.ServeMux` 的路由处理，所有接口遵循 form-urlencoded 输入、JSON 输出的统一约定：

```
POST /camellia/delayQueue/sendMsg
POST /camellia/delayQueue/pullMsg
POST /camellia/delayQueue/longPollingMsg
POST /camellia/delayQueue/ackMsg
POST /camellia/delayQueue/deleteMsg
POST /camellia/delayQueue/getMsg
GET  /camellia/delayQueue/getMonitorData
GET  /camellia/delayQueue/getTopicInfo
GET  /camellia/delayQueue/getTopicInfoList
```

### 5. Monitor（监控模块）

**文件：** `monitor/monitor.go`, `monitor/counter.go`, `monitor/timegap.go`

无锁（lock-free）的监控统计系统：

- **Counter** — 基于 `atomic.Int64` 的 per-topic 操作计数器（send/pull/ack/delete/get/triggerReady/triggerEndLife/triggerTimeout）
- **TimeGap** — 延迟分布统计（count/avg/max），同样基于原子操作
- **周期快照** — 每 `MonitorIntervalSeconds` 秒生成一次快照并重置计数器

### 6. Redis 分布式锁

**文件：** `pkg/lock/redislock.go`

基于 `SET NX PX` 的轻量级分布式锁：

- **获取**：`SET key uuid NX PX ttl`
- **释放**：Lua 脚本确保只有持有者（value == uuid）才能释放
- **用途**：调度器的 CheckTrigger/CheckTimeout/CheckExpire/CheckActive 任务防并发

## Redis 数据结构

### Key 命名规则

所有 Redis key 以 `camellia_delay_queue_` 为前缀，使用 `|` 作为分隔符：

| Key 模式 | Redis 类型 | 说明 |
|----------|-----------|------|
| `camellia_delay_queue_msg\|{ns}\|{topic}\|{msgId}` | STRING | 消息体（JSON） |
| `camellia_delay_queue_waiting\|{hash_tag}` | ZSET | 等待队列 |
| `camellia_delay_queue_ready\|{hash_tag}` | LIST | 就绪队列 |
| `camellia_delay_queue_ack\|{hash_tag}` | ZSET | 确认队列 |
| `camellia_delay_queue_topics\|{ns}` | ZSET | 活跃 topic 集合 |
| `camellia_delay_queue_topics_tmp\|{ns}` | ZSET | 临时 topic 集合（淘汰过渡） |
| `camellia_delay_queue_active_tag\|{ns}\|{topic}` | STRING | 活跃标记 |
| `camellia_delay_queue_inactive_tag\|{ns}\|{topic}` | STRING | 不活跃标记 |
| `camellia_delay_queue_check_{kind}\|{ns}\|{topic}\|~lock` | STRING | 分布式锁 |
| `camellia_delay_queue_publish\|{ns}` | PubSub Channel | 消息就绪通知 |

**Hash Tag：** 格式为 `{|namespace|topic|}`，确保同一 topic 的 waiting/ready/ack 三个队列在 Redis Cluster 中落在同一个 slot，使 Lua 脚本能跨 key 操作。

### Lua 脚本

| 脚本 | 用途 |
|------|------|
| `pullMsgScript` | 原子弹出 Ready Queue 尾部消息并写入 Ack Queue |
| `zremLpushScript` | 原子地从 ZSET 移除消息并推入 LIST（用于 trigger、timeout 流转） |
| `unlockScript` | 安全释放分布式锁（owner check） |

## 启动流程

```
main()
  │
  ├─ 解析环境变量（REDIS_ADDR, REDIS_PASSWORD, LISTEN_ADDR）
  ├─ 创建 Redis 客户端并验证连接
  │
  ├─ 创建核心组件
  │   ├─ Monitor         → 监控统计
  │   ├─ Server          → 核心引擎
  │   ├─ Scheduler       → 后台调度
  │   └─ LongPolling     → 长轮询执行器
  │
  ├─ 启动后台组件
  │   ├─ Monitor.Start()        → 周期快照协程
  │   ├─ Server.Start()         → Ready 事件批量发布协程
  │   ├─ Scheduler.Start()      → 消息调度 + Topic 活跃检查协程
  │   └─ LongPolling.Start()    → PubSub 监听 + 清理协程
  │
  ├─ 注册 HTTP 路由并启动 HTTP 服务
  │
  └─ 等待 SIGINT/SIGTERM → 优雅关闭
       ├─ 停止 Scheduler
       ├─ 停止 LongPolling
       ├─ Shutdown HTTP Server
       └─ 关闭 Redis 连接
```

## 可靠性设计

### 消息不丢失

- 队列操作（pull → ack）通过 Lua 脚本保证原子性
- 消息体和队列引用分离存储，消息体设置了 `expireTime + 3 * endLifeTTL` 的宽松过期时间
- ACK 超时的消息由 `CheckTimeoutMsg` 自动回队

### 消息去重

- 发送时使用 `SET NX` 实现消息 ID 级别的去重
- 终态消息允许被同 ID 新消息覆盖

### 多实例部署

- 所有调度任务使用 Redis 分布式锁，同一时刻同一 topic 的同类任务只有一个实例执行
- topic 活跃标记带本地缓存（30s），减少 Redis 写入频率

### 背压保护

- Scheduler worker pool 满时跳过当前轮次
- LongPolling 每 topic 的 task channel 有容量上限（默认 100000）
- HTTP Server 配置了 `ReadHeaderTimeout` 防止慢连接攻击

## 测试策略

- **单元测试** — 使用 [miniredis](https://github.com/alicebob/miniredis) 内存模拟 Redis，无需外部依赖
- **集成测试** — `integration_test.go` 覆盖完整消息生命周期场景：发送-拉取-确认、延迟投递、重试耗尽、消息过期、去重与覆盖、多 topic 隔离等
- **测试工具** — `testutil/` 提供统一的测试环境构建函数
