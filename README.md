# LiveStream Pro

基于 Spring Boot 的高并发直播互动后端，用于 Java 后端工程师面试技术栈复习。

## 业务背景

模拟直播平台（类 Bilibili 直播 / 斗鱼）的核心业务：

- 主播开播/下播，管理直播间
- 观众进房观看，SSE 模拟视频流传输
- WebSocket STOMP 实时弹幕广播
- 虚拟礼物系统（金币扣减 + 主播收益）
- 主播礼物收益排行榜

## 技术栈

| 类别 | 组件 |
|------|------|
| 框架 | Spring Boot 3.2 / Spring Security / Spring AMQP |
| ORM | MyBatis Plus（乐观锁、分页插件） |
| 数据库 | MySQL 8（分区表、复合索引、HikariCP） |
| 缓存 | Redis（Redisson）+ Caffeine 二级缓存 |
| 消息队列 | RabbitMQ（死信队列、延迟消息、手动 ACK） |
| 长连接 | SSE 视频流 + WebSocket STOMP 弹幕 |
| 熔断限流 | Resilience4j CircuitBreaker |
| 可观测 | Micrometer + Prometheus |

## 核心面试考点

### JUC
- `ThreadPoolExecutor` 七大参数、自定义拒绝策略、执行钩子监控
- `ReentrantReadWriteLock` + `StampedLock` 乐观读，应用于房间配置读写
- `Semaphore` 控制每个直播间最大并发观看数
- `CountDownLatch` 启动时并发初始化 BloomFilter
- `CyclicBarrier` 压测工具中所有线程同步冲击
- `ConcurrentHashMap` + `LongAdder` 高并发观看人数计数
- `BlockingQueue`（有界） 弹幕异步削峰批量写 DB
- `CompletableFuture` 并行聚合直播间实时人数
- `AtomicStampedReference` 演示 ABA 问题及解法

### Redis
- `RBloomFilter`（Redisson）防缓存穿透，用户查询前置过滤
- `RLock` 分布式锁，防并发超扣金币
- 令牌桶（`RRateLimiter`）+ 滑动窗口（ZSet + Lua）双模式限流
- ZSet 实时排行榜（`ZINCRBY` / `ZREVRANGE`）
- Pipeline 批量更新排名，减少 RTT
- JWT 黑名单（SHA-256 hash 作 key，TTL = token 剩余有效期）
- 缓存穿透 / 击穿 / 雪崩的完整防御链路

### MySQL
- `@Version` 乐观锁（MyBatis Plus）用于金币扣减与主播收益更新
- `SELECT FOR UPDATE` 悲观锁对比演示
- 弹幕表按日期 RANGE 分区，降低单表数据量
- 复合索引 `idx_status_category` 覆盖常见查询条件
- HikariCP 连接池调优参数配置

### RabbitMQ
- 死信队列（DLQ）：消费失败 / TTL 过期 → DLQ → 告警补偿
- 延迟消息：利用 `x-message-ttl` + DLQ 路由实现（无需插件）
- 手动 ACK + 幂等消费（Redis 标记已处理 messageId）
- 生产者 Confirm 回调保证消息不丢失

### 高并发设计
- SSE 长连接视频流：`AtomicBoolean` 保证清理逻辑单次执行
- WebSocket STOMP 弹幕广播：`CopyOnWriteArrayList` 管理连接
- 多级缓存：Caffeine L1 → Redis L2 → DB，各级 TTL 随机抖动防雪崩
- 幂等设计三层：BloomFilter 预检 → Redis 精确校验 → DB 唯一键兜底
- `SCAN` 替代 `KEYS` 避免阻塞 Redis

## 目录结构

见 [structure.md](./structure.md)

## 启动

```bash
# 1. 启动基础设施
docker compose up -d

# 2. 等待健康检查通过后启动应用
cd livestream
mvn spring-boot:run

# 3. 压测 (Java 17+)
cd stress-test
javac -d out src/main/java/com/stresstest/StressTestRunner.java
java -cp out com.stresstest.StressTestRunner mixed 100 10000 http://localhost:8080/api
```

## 主要接口

```
POST /api/auth/register       注册
POST /api/auth/login          登录 → 返回 accessToken
POST /api/rooms/{id}/start    开播（需 STREAMER 角色）
GET  /api/rooms/list          直播间列表
POST /api/gifts/send          送礼（核心高并发接口）
POST /api/comments/send       发弹幕（限流：5条/秒/用户）
GET  /api/video/stream/{id}   SSE 视频流（text/event-stream）
GET  /api/ranking/top         排行榜 TOP 50
GET  /actuator/prometheus     Prometheus 指标
```
