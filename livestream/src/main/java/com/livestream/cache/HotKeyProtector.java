package com.livestream.cache;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * 热Key保护服务
 *
 * 面试考点:
 * 1. 热Key问题: 某个Redis key被大量并发访问(如明星直播间/热搜)
 *    - 症状: Redis单个节点CPU飙升, 其他key响应变慢
 *    - 极端情况: 单key QPS > Redis单节点处理能力 (~10万QPS)
 *
 * 2. 解决方案对比:
 *    a) 本地缓存(Caffeine): 每个JVM实例缓存热Key副本, 直接内存读取
 *       优点: 极低延迟(纳秒级), 零Redis压力
 *       缺点: 各实例数据可能短暂不一致, 内存消耗
 *    b) Key分片: 将 hotKey 拆分为 hotKey_0 ~ hotKey_N, 随机读一个
 *       优点: 均摊到多个Redis节点
 *       缺点: 数据一致性维护复杂(写时要更新N个副本)
 *    c) 本地缓存 + Redis: L1=本地(毫秒级TTL) + L2=Redis(秒级TTL) + L3=DB
 *       → 本项目实现的方案
 *
 * 3. 热Key检测方式:
 *    - Redis 4.0+: redis-cli --hotkeys (需开启LFU淘汰策略)
 *    - 代理层(如Twemproxy/Codis)统计访问频率
 *    - 业务层主动上报(本服务中: 访问超过阈值即缓存到本地)
 *
 * 4. volatile-lru vs allkeys-lfu:
 *    面试: 热Key场景推荐 allkeys-lfu (按访问频率淘汰), 比LRU更精准
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HotKeyProtector {

    private final RedisTemplate<String, Object> redisTemplate;

    /**
     * 本地热Key缓存: key → {value, expireAt}
     * 面试: 为什么不直接用Caffeine? 这里演示手动TTL控制
     * 实际生产应直接用 @Cacheable(cacheNames="hotRooms") 或 Caffeine
     */
    private final ConcurrentHashMap<String, LocalEntry> localCache = new ConcurrentHashMap<>();

    // 访问计数器(检测热Key)
    private final ConcurrentHashMap<String, Long> accessCounter = new ConcurrentHashMap<>();

    private static final int HOT_KEY_THRESHOLD    = 100;   // 单JVM实例100次/秒视为热Key
    private static final long LOCAL_TTL_MS         = 1_000; // 本地缓存1秒TTL(短TTL保证最终一致)
    private static final long COUNTER_WINDOW_MS    = 1_000;

    /**
     * 读取数据, 自动热Key检测与本地缓存
     *
     * @param key      Redis key
     * @param loader   Cache miss时的数据加载函数
     */
    public Object get(String key, Supplier<Object> loader) {
        // 1. 查本地缓存(内存, 纳秒级)
        LocalEntry local = localCache.get(key);
        if (local != null && !local.isExpired()) {
            return local.value;
        }

        // 2. 记录访问次数, 检测热Key
        long count = accessCounter.merge(key, 1L, Long::sum);
        if (count == 1) {
            // 第一次访问, 1秒后重置计数
            Thread.ofVirtual().start(() -> {    // Java 21 虚拟线程; Java 17 用 new Thread()
                try { Thread.sleep(COUNTER_WINDOW_MS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                accessCounter.remove(key);
            });
        }

        // 3. 查Redis(毫秒级)
        Object value = redisTemplate.opsForValue().get(key);
        if (value == null) {
            value = loader.get();
            if (value != null) {
                redisTemplate.opsForValue().set(key, value, Duration.ofMinutes(5));
            }
        }

        // 4. 热Key判定: 缓存到本地
        if (count >= HOT_KEY_THRESHOLD && value != null) {
            localCache.put(key, new LocalEntry(value, System.currentTimeMillis() + LOCAL_TTL_MS));
            log.info("[HotKey] 检测到热Key: {}, 已缓存到本地, count={}", key, count);
        }

        return value;
    }

    /**
     * Key分片方案演示 (适合写少读多的热Key, 如配置数据)
     * 将一个key分散到N个副本, 读时随机选一个
     *
     * 面试: 分片副本如何保证数据一致?
     * 答: 写时用Pipeline同时更新N个副本; 或接受短暂不一致(最终一致)
     */
    public String getShardKey(String baseKey, int shardCount) {
        int shard = (int)(Thread.currentThread().getId() % shardCount);
        return baseKey + "_shard_" + shard;
    }

    public void setWithSharding(String baseKey, Object value, int shardCount, Duration ttl) {
        redisTemplate.executePipelined(
                (org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                    for (int i = 0; i < shardCount; i++) {
                        String shardKey = baseKey + "_shard_" + i;
                        conn.stringCommands().setEx(
                                shardKey.getBytes(),
                                ttl.getSeconds(),
                                serializeValue(value)
                        );
                    }
                    return null;
                });
    }

    /** 使缓存失效(写操作后) */
    public void invalidate(String key) {
        localCache.remove(key);
        redisTemplate.delete(key);
    }

    private byte[] serializeValue(Object value) {
        return value.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    private record LocalEntry(Object value, long expireAt) {
        boolean isExpired() { return System.currentTimeMillis() > expireAt; }
    }
}
