# 项目结构

```
java-backend/
├── README.md
├── structure.md
├── docker-compose.yml                    # MySQL 8 + Redis 7 + RabbitMQ 3.12
├── docker/
│   └── init-db/
│       └── 01-schema.sql                 # 建表 + 测试数据（分区表/复合索引）
│
├── livestream/                           # Spring Boot 主项目
│   ├── pom.xml
│   └── src/main/
│       ├── resources/
│       │   └── application.yml           # 全量配置（HikariCP/Redis/RabbitMQ/Resilience4j）
│       └── java/com/livestream/
│           ├── LiveStreamApplication.java
│           │
│           ├── config/
│           │   ├── ThreadPoolConfig.java  # 自定义线程池（七大参数+监控钩子）
│           │   ├── RedisConfig.java       # Redisson + Caffeine 二级缓存
│           │   ├── RabbitConfig.java      # 交换机/队列/死信/延迟消息配置
│           │   ├── WebSocketConfig.java   # STOMP 弹幕 WebSocket
│           │   ├── SecurityConfig.java    # JWT + Spring Security
│           │   ├── MyBatisPlusConfig.java # 乐观锁插件 + 分页插件
│           │   └── AsyncConfig.java       # @Async 线程池 + 异常处理器
│           │
│           ├── concurrent/                # JUC 核心并发组件
│           │   ├── RoomCapacityManager.java   # Semaphore 限制进房并发
│           │   │                              # ConcurrentHashMap + LongAdder 计数
│           │   └── StreamStateManager.java    # StampedLock 乐观读
│           │                                  # ReentrantReadWriteLock 全局状态
│           │
│           ├── cache/
│           │   ├── BloomFilterService.java    # Redisson RBloomFilter 防缓存穿透
│           │   └── RateLimiterService.java    # 令牌桶 + 滑动窗口(Lua) + 固定窗口
│           │
│           ├── security/
│           │   ├── JwtUtil.java               # JWT 生成/解析/剩余TTL
│           │   ├── JwtAuthFilter.java         # JWT 过滤器 + Redis 黑名单（SHA-256）
│           │   └── UserDetailsServiceImpl.java
│           │
│           ├── model/
│           │   ├── entity/                    # User / LiveRoom / Gift / GiftRecord
│           │   │   ├── UserCoin.java          #   @Version 乐观锁
│           │   │   └── StreamerRevenue.java   #   @Version 乐观锁
│           │   ├── dto/                       # LoginRequest / RegisterRequest / ...
│           │   └── vo/                        # LiveRoomVO / RankingVO
│           │
│           ├── mapper/                        # MyBatis Plus BaseMapper
│           │   ├── UserMapper.java
│           │   ├── UserCoinMapper.java        # findByUserId / deductCoins
│           │   ├── LiveRoomMapper.java        # findLiveRooms(JOIN) / increment/decrement
│           │   ├── GiftRecordMapper.java
│           │   ├── StreamerRevenueMapper.java
│           │   ├── GiftMapper.java
│           │   └── CommentMapper.java
│           │
│           ├── service/impl/
│           │   ├── UserServiceImpl.java       # 注册(DuplicateKey) / 多级缓存防穿透/击穿
│           │   ├── GiftServiceImpl.java       # 完整链路: 限流→幂等→分布式锁→乐观锁→MQ
│           │   ├── CommentServiceImpl.java    # BlockingQueue削峰 + WebSocket广播
│           │   ├── LiveRoomServiceImpl.java   # CompletableFuture并行 + SCAN + 延迟消息
│           │   ├── RankingServiceImpl.java    # ZSet排行榜 + Pipeline批量 + 批量IN查询
│           │   └── VideoStreamServiceImpl.java # SSE长连接 + AtomicBoolean清理
│           │
│           ├── mq/
│           │   ├── message/GiftMessage.java
│           │   ├── producer/GiftMessageProducer.java   # CorrelationData Confirm回调
│           │   └── consumer/
│           │       ├── GiftMessageConsumer.java        # 手动ACK + 幂等消费
│           │       └── DeadLetterConsumer.java         # DLQ告警 + 延迟通知消费
│           │
│           ├── controller/
│           │   ├── AuthController.java
│           │   ├── LiveRoomController.java
│           │   ├── GiftController.java
│           │   ├── CommentController.java     # HTTP + WebSocket STOMP 双入口
│           │   ├── VideoStreamController.java # SSE text/event-stream
│           │   └── RankingController.java
│           │
│           ├── metrics/
│           │   ├── DataInitializer.java       # 启动时 CountDownLatch 并发预热 BloomFilter
│           │   ├── CommentFlusher.java        # @Scheduled 批量刷弹幕到 DB
│           │   └── SystemMetrics.java         # Micrometer Gauge 自定义指标
│           │
│           └── common/
│               ├── Result.java
│               └── exception/
│                   ├── BusinessException.java
│                   └── GlobalExceptionHandler.java  # 熔断器异常 → 429
│
│   └── src/test/java/com/livestream/
│       └── concurrent/
│           └── JucDemoTest.java               # JUC 10个工具类纯Java演示（无Spring依赖）
│
└── stress-test/
    └── src/main/java/com/stresstest/
        └── StressTestRunner.java              # 自研压测：CyclicBarrier+CountDownLatch+LongAdder
                                               # 输出 QPS / p50 / p95 / p99 / 延迟分布直方图
```

## 关键设计决策

| 场景 | 方案 | 备选 |
|------|------|------|
| 防缓存穿透 | BloomFilter + 缓存空值 | 仅缓存空值 |
| 防缓存击穿 | 分布式互斥锁（setnx） | 本地锁（单实例） |
| 防缓存雪崩 | TTL 随机抖动 | 多级缓存 |
| 金币扣减并发 | 乐观锁（@Version）+ 重试 | 悲观锁（FOR UPDATE） |
| 弹幕高吞吐 | 内存 BlockingQueue + 批量写 | 直接写 DB |
| 延迟消息 | TTL + DLQ 路由 | RabbitMQ Delayed Plugin |
| 观看人数统计 | Redis 计数 + 定时 SCAN 同步 DB | 每次写 DB |
| 视频流 | SSE + 心跳 | WebSocket / HLS |
