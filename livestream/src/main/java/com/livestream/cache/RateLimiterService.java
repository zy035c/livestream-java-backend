package com.livestream.cache;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.*;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Redis 分布式限流服务
 *
 * 面试考点:
 * 1. 四种限流算法:
 *    a) 固定窗口: INCR+EXPIRE, 简单但边界突刺(窗口切换时可能2倍流量)
 *    b) 滑动窗口: ZSet存时间戳, 精确但内存开销O(请求数)
 *    c) 漏桶: 匀速处理, 无法应对合法突发
 *    d) 令牌桶: 平均速率+允许突发, 最适合API限流 (本项目默认策略)
 *
 * 2. Lua脚本原子性:
 *    Redis单线程执行Lua, 期间不切换其他命令, 保证原子性
 *    不能用MULTI/EXEC替代: pipeline无原子保证, 事务无法读取中间结果
 *
 * 3. RRateLimiter vs 自实现: Redisson封装了分布式令牌桶, 推荐使用
 *    自实现滑动窗口适合面试展示底层原理
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RateLimiterService {

    private final RedissonClient redissonClient;
    private final RedisTemplate<String, Object> redisTemplate;

    // ============================================================
    // 令牌桶 (基于Redisson RRateLimiter)
    // 面试: 令牌桶 vs 漏桶?
    // 令牌桶: 桶中存令牌, 令牌按速率生成, 请求消耗令牌, 支持突发
    // 漏桶: 请求进桶, 匀速流出, 不支持突发, 超出容量直接丢弃
    // ============================================================
    public boolean tryAcquireTokenBucket(String key, long rate, int permits) {
        RRateLimiter rateLimiter = redissonClient.getRateLimiter(key);
        // trySetRate是幂等的: 已存在时不重置
        rateLimiter.trySetRate(RateType.OVERALL, rate, 1, RateIntervalUnit.SECONDS);
        boolean acquired = rateLimiter.tryAcquire(permits, 0, TimeUnit.MILLISECONDS);
        if (!acquired) {
            log.debug("[RateLimit:TokenBucket] 触发限流, key={}", key);
        }
        return acquired;
    }

    // ============================================================
    // 滑动窗口 (基于Redis ZSet + Lua脚本)
    // 面试: 为什么用Lua? 保证ZREMRANGEBYSCORE+ZCARD+ZADD的原子性
    // member格式: {timestamp}-{nanoTime} 保证唯一性(不依赖random)
    // ============================================================
    private static final DefaultRedisScript<Long> SLIDING_WINDOW_SCRIPT =
            new DefaultRedisScript<>("""
                local key = KEYS[1]
                local windowStart = tonumber(ARGV[1])
                local now = tonumber(ARGV[2])
                local maxCount = tonumber(ARGV[3])
                local ttlSeconds = tonumber(ARGV[4])
                local member = ARGV[5]

                -- 删除窗口外过期记录
                redis.call('ZREMRANGEBYSCORE', key, '-inf', windowStart)

                local count = tonumber(redis.call('ZCARD', key))

                if count < maxCount then
                    redis.call('ZADD', key, now, member)
                    redis.call('EXPIRE', key, ttlSeconds)
                    return 1
                end
                return 0
            """, Long.class);

    public boolean tryAcquireSlidingWindow(String key, long windowMs, int maxCount) {
        String redisKey = "ratelimit:sw:" + key;
        long now = System.currentTimeMillis();
        long windowStart = now - windowMs;
        // 用nanoTime保证member唯一, 不依赖random
        String member = now + "-" + System.nanoTime();
        long ttlSeconds = windowMs / 1000 + 2;

        Long result = redisTemplate.execute(
                SLIDING_WINDOW_SCRIPT,
                List.of(redisKey),
                String.valueOf(windowStart),
                String.valueOf(now),
                String.valueOf(maxCount),
                String.valueOf(ttlSeconds),
                member
        );
        return Long.valueOf(1L).equals(result);
    }

    // ============================================================
    // 固定窗口 (最简单, 演示INCR+EXPIRE原子问题)
    // 面试: INCR后EXPIRE中间宕机怎么办? key永不过期
    // 修复: 用Lua脚本或SET key value EX seconds NX
    // ============================================================
    private static final DefaultRedisScript<Long> FIXED_WINDOW_SCRIPT =
            new DefaultRedisScript<>("""
                local current = redis.call('INCR', KEYS[1])
                if current == 1 then
                    redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
                end
                return current
            """, Long.class);

    public boolean tryAcquireFixedWindow(String key, int maxCount, long windowSeconds) {
        String redisKey = "ratelimit:fw:" + key;
        Long count = redisTemplate.execute(
                FIXED_WINDOW_SCRIPT,
                List.of(redisKey),
                String.valueOf(maxCount),
                String.valueOf(windowSeconds)
        );
        return count != null && count <= maxCount;
    }

    // ============================================================
    // 业务快捷方法
    // ============================================================

    /** 弹幕限流: 每用户每秒最多5条 (令牌桶) */
    public boolean checkCommentRateLimit(Long userId) {
        return tryAcquireTokenBucket("ratelimit:comment:user:" + userId, 5, 1);
    }

    /** 送礼限流: 每用户1秒内最多3次 (滑动窗口) */
    public boolean checkGiftRateLimit(Long userId) {
        return tryAcquireSlidingWindow("gift:user:" + userId, 1000L, 3);
    }

    /** 接口级限流: 每IP每分钟最多200次 (固定窗口) */
    public boolean checkApiRateLimit(String ip) {
        return tryAcquireFixedWindow("api:ip:" + ip, 200, 60);
    }
}
