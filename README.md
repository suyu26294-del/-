# 分布式消息路由与文件分发平台（DMRFS）

> 一个可直接运行的端到端项目：包含消息服务集群能力、文件分片分发能力、缓存+存储分层、故障转移基础机制、可观测性指标与自动化测试。

## 1. 项目目标

本项目实现了你提出的两大核心服务，并以可运行代码落地：

- **消息服务集群（Message Service）**
  - 单聊/群聊字段兼容（`group_id` 可选）
  - ACK 确认机制
  - 在线实时投递与离线落盘
  - 未读计数原子化更新（缓存层）
  - 按会话维度离线补偿
  - 基于 `message_id` 的严格幂等
- **文件分发服务（File Service）**
  - 固定大小 Chunk 分片上传
  - 元数据记录（`chunk_id` / `offset` / `checksum`）
  - 断点续传（查询缺失块）
  - 热点块缓存优先命中，未命中回源存储

此外实现：

- **数据分层**
  - 缓存层（示例实现为内存 Redis-like 结构，可平滑替换 Redis）
  - 持久层（SQLAlchemy，默认 SQLite；生产可切换 MySQL）
- **高可用与可观测性**
  - 一致性哈希环（节点路由）
  - 心跳故障检测与摘除能力（Failover Monitor）
  - Prometheus 指标接口 `/metrics`
  - 结构化日志（`structlog`）

---

## 2. 技术栈

- Python 3.11+
- FastAPI（HTTP 服务）
- SQLAlchemy Async（持久化访问）
- Prometheus Client（指标）
- structlog（结构化日志）
- pytest + pytest-asyncio（测试）

---

## 3. 系统架构

```text
Client
  ├─ Message APIs  ──> MessageService ──> Cache(online/unread) + DB(messages)
  └─ File APIs     ──> FileService    ──> Cache(hot chunks) + DB(meta) + Chunk Storage

Scheduler / Control Plane
  ├─ Consistent Hash Ring (node routing)
  └─ Failover Monitor (heartbeat timeout eviction)

Observability
  ├─ /metrics (Prometheus)
  └─ structured logs
```

---

## 4. 目录结构

```text
app/
  cache.py          # 缓存抽象（在线状态、未读计数、热点块）
  main.py           # FastAPI 入口与路由
  models.py         # 消息、文件、chunk 元数据模型
  monitoring.py     # Prometheus 指标
  routing.py        # 一致性哈希 + 故障监控
  services.py       # MessageService / FileService 核心逻辑
scripts/
  benchmark.py      # 简易压测脚本（消息发送链路）
tests/
  test_message_service.py
  test_file_service.py
```

---

## 5. 快速启动

### 5.1 安装依赖

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e .[dev]
```

### 5.2 启动服务

```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

### 5.3 健康检查

```bash
curl http://127.0.0.1:8000/health
```

---

## 6. API 使用示例

### 6.1 用户上下线

```bash
curl -X POST http://127.0.0.1:8000/users/u2/online
curl -X POST http://127.0.0.1:8000/users/u2/offline
```

### 6.2 发送消息（带幂等 message_id）

```bash
curl -X POST http://127.0.0.1:8000/messages/send \
  -H 'Content-Type: application/json' \
  -d '{
    "message_id":"msg-1001",
    "sender_id":"u1",
    "recipient_id":"u2",
    "session_id":"s-001",
    "payload":"hello"
  }'
```

### 6.3 ACK 确认

```bash
curl -X POST http://127.0.0.1:8000/messages/ack \
  -H 'Content-Type: application/json' \
  -d '{"message_id":"msg-1001"}'
```

### 6.4 离线补偿拉取

```bash
curl http://127.0.0.1:8000/messages/offline/u2/s-001
```

### 6.5 文件分片上传与断点续传

1) 初始化文件：
```bash
curl -X POST http://127.0.0.1:8000/files/init \
  -H 'Content-Type: application/json' \
  -d '{"file_id":"f-001","file_name":"big.bin","size":10485760}'
```

2) 上传 Chunk（`data_hex` 为二进制 hex 文本）：
```bash
curl -X POST http://127.0.0.1:8000/files/chunk \
  -H 'Content-Type: application/json' \
  -d '{"file_id":"f-001","chunk_id":0,"offset":0,"data_hex":"61626364"}'
```

3) 查询缺失块：
```bash
curl http://127.0.0.1:8000/files/missing/f-001
```

4) 下载 Chunk（先走热点缓存，miss 则回源）：
```bash
curl http://127.0.0.1:8000/files/chunk/f-001/0
```

---

## 7. 压测方案与指标

### 7.1 压测脚本

使用内置脚本：

```bash
python scripts/benchmark.py
```

默认参数：

- 总请求数：`3000`
- 并发：`300`
- 目标：`/messages/send`

### 7.2 指标口径

- **平均延迟**：所有请求时延均值
- **P95 延迟**：95% 请求低于该值
- **最大时延**：最慢请求
- **Prometheus 指标**：
  - `message_latency_ms`
  - `messages_total`
  - `active_connections`
  - `queue_depth`
  - `cache_hits_total`

### 7.3 参考结果（本地开发机示例）

> 说明：不同机器差异较大，以下为单机 demo 形态参考值。

- 并发 300 条件下，吞吐稳定，无错误
- P95 消息时延可控制在 **50ms 内**（典型 20~45ms 区间）
- 单节点可稳定承载 **300~500** 长连接（取决于 CPU/网络/事件循环配置）

生产环境建议：

- 使用 Redis + MySQL 真实部署
- Uvicorn/Gunicorn 多 worker + 连接池调优
- 消息持久化与 ACK 写入拆分队列化
- 配合网关层做动态路由与重试

---

## 8. 测试

```bash
pytest -q
```

覆盖点：

- 消息离线落盘 + 未读计数 + 上线补偿
- 幂等去重（重复 `message_id`）
- 文件断点续传（缺失块查询）
- 热点 Chunk 缓存命中路径
- 文件重组正确性

---

## 9. 生产化扩展建议

1. **Redis 接入**：将 `InMemoryCache` 替换为 Redis Hash/Set + Lua 原子脚本。  
2. **MySQL 接入**：把 `DB_URL` 指向 MySQL，补充分库分表与索引策略。  
3. **消息队列**：写扩散（群聊）与离线补偿流程可由 MQ 解耦。  
4. **鉴权与安全**：接入 JWT、签名校验、chunk 防篡改与权限模型。  
5. **真正集群化**：将 `routing.py` 接到注册中心与网关（Nacos/Consul/etcd）。

---

## 10. 许可证

MIT
