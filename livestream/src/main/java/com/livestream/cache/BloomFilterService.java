package com.livestream.cache;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;

/**
 * BloomFilter服务 - 防缓存穿透
 *
 * 面试考点:
 * 1. 缓存穿透: 查询一定不存在的数据 -> 绕过缓存直接打DB
 *    解决方案A: 缓存空值 (浪费内存, 有时效性问题)
 *    解决方案B: BloomFilter (本项目使用, 内存高效但有误判率)
 *
 * 2. BloomFilter原理:
 *    - 多个Hash函数 + Bit数组
 *    - 插入: 多个Hash位置置1
 *    - 查询: 所有Hash位置都为1 -> 可能存在; 有0 -> 一定不存在
 *    - 只能判断"一定不存在"和"可能存在"
 *    - 不支持删除 (计数布隆过滤器支持)
 *
 * 3. 误判率 vs 内存: 误判率越低需要越多bit
 *    1百万元素, 误判率1% -> 约9.6Mbit ≈ 1.2MB
 *
 * 4. Redisson RBloomFilter: 基于Redis实现, 支持分布式
 *
 * 使用场景: 用户查询前先问BloomFilter, 不存在直接返回, 存在再查缓存/DB
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class BloomFilterService {

    private final RedissonClient redissonClient;

    @Value("${livestream.redis.bloom-filter-expected-insertions:1000000}")
    private long expectedInsertions;

    @Value("${livestream.redis.bloom-filter-false-probability:0.01}")
    private double falseProbability;

    private RBloomFilter<Long> userBloomFilter;
    private RBloomFilter<String> idempotentBloomFilter;

    @PostConstruct
    public void init() {
        // 用户ID布隆过滤器 - 防止无效用户ID查询穿透
        userBloomFilter = redissonClient.getBloomFilter("bf:user:ids");
        if (!userBloomFilter.isExists()) {
            userBloomFilter.tryInit(expectedInsertions, falseProbability);
            log.info("[BloomFilter] 用户布隆过滤器初始化, expectedInsertions={}, falseProbability={}",
                    expectedInsertions, falseProbability);
        }

        // 幂等键布隆过滤器 - 快速判断礼物请求是否已处理
        idempotentBloomFilter = redissonClient.getBloomFilter("bf:gift:idempotent");
        if (!idempotentBloomFilter.isExists()) {
            idempotentBloomFilter.tryInit(5_000_000L, 0.001);
        }
    }

    /**
     * 检查用户是否可能存在
     * @return false = 一定不存在(直接返回404); true = 可能存在(继续查缓存/DB)
     */
    public boolean mightExistUser(Long userId) {
        return userBloomFilter.contains(userId);
    }

    public void addUser(Long userId) {
        userBloomFilter.add(userId);
        log.debug("[BloomFilter] 添加用户ID: {}", userId);
    }

    /**
     * 幂等键检查 - 快速过滤已处理的礼物请求
     * 注意: BloomFilter只做初筛, 最终幂等保证还需DB的unique key
     */
    public boolean mightProcessedIdempotentKey(String key) {
        return idempotentBloomFilter.contains(key);
    }

    public void markIdempotentKey(String key) {
        idempotentBloomFilter.add(key);
    }

    public long userCount() {
        return userBloomFilter.count();
    }
}
