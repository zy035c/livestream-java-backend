package com.livestream.concurrent;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 雪花算法 (Snowflake) 分布式ID生成器
 *
 * 面试考点:
 * 1. ID结构 (64bit):
 *    [0][41位时间戳][10位workerId][12位序列号]
 *    - 符号位: 始终0 (正数)
 *    - 时间戳: 当前ms - 起始时间, 可用约69年
 *    - workerId: 5位datacenterId + 5位machineId, 支持1024个节点
 *    - 序列号: 同一ms内自增, 支持每ms 4096个ID
 *    → 理论QPS: 4096 * 1000 = 4,096,000/s
 *
 * 2. 优点: 趋势递增(有利于B+树索引插入), 不依赖DB, 高性能
 *    缺点: 时钟回拨问题 (服务器时间倒退导致ID重复)
 *
 * 3. 时钟回拨解决方案:
 *    a) 回拨幅度小(<=5ms): 等待时钟追上来再生成
 *    b) 回拨幅度大: 抛异常, 报警, 人工介入
 *    c) 借用未来序列号: 使用扩展位记录回拨次数 (百度UidGenerator方案)
 *    d) 每次启动时向注册中心申请workerId, 保证唯一 (美团Leaf方案)
 *
 * 4. 对比其他方案:
 *    - DB自增: 简单但单点瓶颈, 不适合分库分表
 *    - UUID: 无序, 索引性能差, 存储大(36字节)
 *    - 号段模式(Leaf-segment): 批量从DB取号段, 减少DB压力
 *    - Redis INCR: 需考虑持久化和Redis可用性
 *
 * 5. volatile用途:
 *    - lastTimestamp: 多线程可见性, 防止使用陈旧时间戳
 *    - synchronized: 保证同一ms内序列号正确自增
 */
@Slf4j
public class SnowflakeIdGenerator {

    // ============================================================
    // Bit分配
    // ============================================================
    private static final long EPOCH           = 1704067200000L; // 2024-01-01 基准时间
    private static final long WORKER_ID_BITS  = 5L;
    private static final long DATACENTER_BITS = 5L;
    private static final long SEQUENCE_BITS   = 12L;

    private static final long MAX_WORKER_ID   = ~(-1L << WORKER_ID_BITS);    // 31
    private static final long MAX_DATACENTER  = ~(-1L << DATACENTER_BITS);   // 31

    private static final long WORKER_SHIFT    = SEQUENCE_BITS;               // 12
    private static final long DATACENTER_SHIFT= SEQUENCE_BITS + WORKER_ID_BITS; // 17
    private static final long TIMESTAMP_SHIFT = SEQUENCE_BITS + WORKER_ID_BITS + DATACENTER_BITS; // 22

    private static final long SEQUENCE_MASK   = ~(-1L << SEQUENCE_BITS);     // 4095

    // ============================================================
    // 实例状态
    // ============================================================
    private final long workerId;
    private final long datacenterId;
    private long sequence = 0L;

    /**
     * volatile: 保证多线程可见性
     * 面试: volatile为什么不能保证原子性?
     * 答: volatile只保证读写的可见性和有序性(禁止指令重排),
     *     但i++这类复合操作(read-modify-write)不原子
     *     需要原子性请用AtomicLong或synchronized
     */
    private volatile long lastTimestamp = -1L;

    // 单例: Spring Bean注入时使用workerId=1
    private static final SnowflakeIdGenerator INSTANCE = new SnowflakeIdGenerator(1, 1);

    public SnowflakeIdGenerator(long workerId, long datacenterId) {
        if (workerId > MAX_WORKER_ID || workerId < 0) {
            throw new IllegalArgumentException("workerId must be in [0, " + MAX_WORKER_ID + "]");
        }
        if (datacenterId > MAX_DATACENTER || datacenterId < 0) {
            throw new IllegalArgumentException("datacenterId must be in [0, " + MAX_DATACENTER + "]");
        }
        this.workerId = workerId;
        this.datacenterId = datacenterId;
    }

    public static SnowflakeIdGenerator getInstance() {
        return INSTANCE;
    }

    /**
     * 生成下一个ID
     * synchronized: 保证同一ms内sequence正确自增
     * 面试: 这里能用CAS替换synchronized吗?
     * 答: 不太适合 —— 需要同时更新sequence和lastTimestamp两个变量,
     *     CAS无法原子更新两个字段(除非封装为一个对象, 但性能不一定更好)
     */
    public synchronized long nextId() {
        long timestamp = currentMs();

        // 时钟回拨检测
        if (timestamp < lastTimestamp) {
            long backOff = lastTimestamp - timestamp;
            if (backOff <= 5L) {
                // 小幅回拨: 等待时钟追上
                try {
                    Thread.sleep(backOff * 2);
                    timestamp = currentMs();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                if (timestamp < lastTimestamp) {
                    throw new RuntimeException("时钟回拨超时, backOff=" + backOff + "ms");
                }
            } else {
                // 大幅回拨: 直接报错, 人工介入
                throw new RuntimeException("时钟回拨过大: " + backOff + "ms, 需人工处理");
            }
        }

        if (lastTimestamp == timestamp) {
            // 同一毫秒内: 序列号自增
            sequence = (sequence + 1) & SEQUENCE_MASK;
            if (sequence == 0) {
                // 同一ms内序列号用尽(4096个), 等待下一ms
                timestamp = waitNextMs(lastTimestamp);
            }
        } else {
            // 新的ms: 序列号重置
            sequence = 0L;
        }

        lastTimestamp = timestamp;

        // 位拼装
        return ((timestamp - EPOCH) << TIMESTAMP_SHIFT)
                | (datacenterId << DATACENTER_SHIFT)
                | (workerId << WORKER_SHIFT)
                | sequence;
    }

    private long waitNextMs(long lastTs) {
        long ts = currentMs();
        while (ts <= lastTs) ts = currentMs();
        return ts;
    }

    private long currentMs() {
        return System.currentTimeMillis();
    }

    /** 从ID中解析时间戳 (方便问题排查) */
    public static long parseTimestamp(long id) {
        return (id >> TIMESTAMP_SHIFT) + EPOCH;
    }

    /** 从ID中解析workerId */
    public static long parseWorkerId(long id) {
        return (id >> WORKER_SHIFT) & MAX_WORKER_ID;
    }
}
