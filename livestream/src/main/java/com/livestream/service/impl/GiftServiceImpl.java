package com.livestream.service.impl;

import com.livestream.cache.BloomFilterService;
import com.livestream.cache.RateLimiterService;
import com.livestream.common.exception.BusinessException;
import com.livestream.config.RabbitConfig;
import com.livestream.mapper.*;
import com.livestream.model.dto.SendGiftRequest;
import com.livestream.model.entity.*;
import com.livestream.mq.message.GiftMessage;
import com.livestream.mq.producer.GiftMessageProducer;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.concurrent.TimeUnit;

/**
 * 礼物服务 - 高并发核心
 *
 * 完整链路 (面试时可逐步展开):
 * ┌─────────────────────────────────────────────────────────────────┐
 * │ 1. 限流(滑动窗口) → 2. 幂等预检(BloomFilter+Redis)             │
 * │ 3. 分布式锁(Redisson) → 4. 查礼物/房间信息                     │
 * │ 5. 乐观锁扣金币(@Version+重试) → 6. 写礼物记录(DB唯一键兜底)  │
 * │ 7. 乐观锁更新主播收益 → 8. 更新Redis排行榜(ZSet)               │
 * │ 9. 标记幂等键 → 10. 发MQ通知 → 11. 释放锁                     │
 * └─────────────────────────────────────────────────────────────────┘
 *
 * 面试考点:
 * 1. 为什么需要分布式锁+乐观锁双重保护?
 *    - 分布式锁: 防止同一用户并发请求同时进入扣款逻辑(外层粗粒度保护)
 *    - 乐观锁: 防止分布式锁失效(超时)后的并发冲突(内层精确保护)
 *
 * 2. 幂等设计:
 *    - BloomFilter: O(1)快速预检, 有误判(可能存在但实际未处理) → 继续精确校验
 *    - Redis精确校验: 已处理则直接返回, 防重入
 *    - DB唯一键: 最终兜底, 防止Redis崩溃时的漏检
 *
 * 3. 乐观锁重试为什么不超过3次?
 *    答: 超过3次说明该数据热点竞争激烈, 此时应降级(排队/限流), 而非无限重试
 *
 * 4. @CircuitBreaker: 当礼物服务失败率>50%时熔断, 快速失败避免级联故障
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class GiftServiceImpl {

    private final UserCoinMapper userCoinMapper;
    private final GiftMapper giftMapper;
    private final GiftRecordMapper giftRecordMapper;
    private final StreamerRevenueMapper revenueMapper;
    private final LiveRoomMapper liveRoomMapper;
    private final GiftMessageProducer producer;
    private final RedissonClient redissonClient;
    private final BloomFilterService bloomFilterService;
    private final RateLimiterService rateLimiterService;
    private final RedisTemplate<String, Object> redisTemplate;

    private static final String GIFT_LOCK_PREFIX = "lock:gift:sender:";
    public static final String RANKING_KEY = "ranking:streamer:total";

    @Transactional(rollbackFor = Exception.class, isolation = Isolation.READ_COMMITTED)
    @CircuitBreaker(name = "giftService", fallbackMethod = "sendGiftFallback")
    public GiftRecord sendGift(Long senderId, SendGiftRequest req) {
        // ── Step 1: 频率限流 ──────────────────────────────────────────
        if (!rateLimiterService.checkGiftRateLimit(senderId)) {
            throw new BusinessException(429, "操作太频繁");
        }

        // ── Step 2: 幂等预检 ─────────────────────────────────────────
        String idempotentKey = req.getIdempotentKey();
        if (bloomFilterService.mightProcessedIdempotentKey(idempotentKey)) {
            String redisKey = "idempotent:gift:" + idempotentKey;
            if (Boolean.TRUE.equals(redisTemplate.hasKey(redisKey))) {
                log.warn("[Gift] 重复请求: idempotentKey={}", idempotentKey);
                throw new BusinessException(409, "请求已处理");
            }
        }

        // ── Step 3: 分布式锁 (每个用户独立锁, 减小锁粒度) ──────────
        RLock lock = redissonClient.getLock(GIFT_LOCK_PREFIX + senderId);
        try {
            if (!lock.tryLock(3, 10, TimeUnit.SECONDS)) {
                throw new BusinessException(429, "系统繁忙, 请稍后再试");
            }
            return doSendGift(senderId, req, idempotentKey);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BusinessException("操作被中断");
        } finally {
            if (lock.isHeldByCurrentThread()) lock.unlock();
        }
    }

    private GiftRecord doSendGift(Long senderId, SendGiftRequest req, String idempotentKey) {
        // ── Step 4: 查礼物 & 房间 ────────────────────────────────────
        Gift gift = giftMapper.selectById(req.getGiftId());
        if (gift == null || gift.getStatus() != 1) {
            throw new BusinessException("礼物不存在或已下架");
        }
        LiveRoom room = liveRoomMapper.selectById(req.getRoomId());
        if (room == null || !"LIVE".equals(room.getStatus())) {
            throw new BusinessException("直播间不存在或已下播");
        }
        long totalCost = (long) gift.getCoinPrice() * req.getCount();

        // ── Step 5: 乐观锁扣金币 (最多重试3次) ─────────────────────
        deductCoinsOptimistic(senderId, totalCost);

        // ── Step 6: 写礼物记录 (DB唯一键兜底幂等) ───────────────────
        GiftRecord record = buildRecord(req, room, gift, senderId, totalCost, idempotentKey);
        try {
            giftRecordMapper.insert(record);
        } catch (DuplicateKeyException e) {
            log.warn("[Gift] 幂等键DB冲突: {}", idempotentKey);
            throw new BusinessException(409, "请求已处理");
        }

        // ── Step 7: 更新主播收益 (乐观锁) ───────────────────────────
        updateStreamerRevenue(room.getStreamerId(), totalCost);

        // ── Step 8: 更新Redis ZSet排行榜 ─────────────────────────────
        redisTemplate.opsForZSet().incrementScore(
                RANKING_KEY, room.getStreamerId().toString(), (double) totalCost);

        // ── Step 9: 标记幂等键 ────────────────────────────────────────
        bloomFilterService.markIdempotentKey(idempotentKey);
        redisTemplate.opsForValue().set(
                "idempotent:gift:" + idempotentKey, "1", Duration.ofHours(24));

        // ── Step 10: 发MQ通知 (异步, 不阻塞主流程) ───────────────────
        producer.sendGiftMessage(new GiftMessage(
                senderId, room.getStreamerId(), req.getRoomId(),
                gift.getName(), gift.getIcon(), req.getCount(), totalCost));

        log.info("[Gift] 送礼成功: sender={}, room={}, gift={}, cost={}",
                senderId, req.getRoomId(), gift.getName(), totalCost);
        return record;
    }

    /**
     * 乐观锁扣减金币
     * 面试: MyBatis Plus @Version如何工作?
     * 执行: UPDATE user_coin SET coins=?, version=version+1
     *       WHERE user_id=? AND version=?  (旧version)
     * 若影响行数=0说明version被别人改了, 需重试
     */
    private void deductCoinsOptimistic(Long userId, long amount) {
        int maxRetries = 3;
        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            UserCoin coin = userCoinMapper.findByUserId(userId);
            if (coin == null) throw new BusinessException("金币账户不存在");
            if (coin.getCoins() < amount) throw new BusinessException(400, "金币余额不足");

            coin.setCoins(coin.getCoins() - amount);
            // updateById会在WHERE中自动加version条件, 并将version+1
            int rows = userCoinMapper.updateById(coin);
            if (rows > 0) return;  // 成功

            // 版本冲突: 短暂退避后重试
            if (attempt < maxRetries) {
                try { Thread.sleep(10L * attempt); }
                catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new BusinessException("操作被中断");
                }
                log.debug("[Gift] 乐观锁冲突重试: attempt={}, userId={}", attempt, userId);
            }
        }
        throw new BusinessException(429, "系统繁忙, 请稍后重试");
    }

    private void updateStreamerRevenue(Long streamerId, long coins) {
        for (int i = 0; i < 3; i++) {
            StreamerRevenue revenue = revenueMapper.findByStreamerId(streamerId);
            if (revenue == null) return;
            revenue.setTotalCoins(revenue.getTotalCoins() + coins);
            if (revenueMapper.updateById(revenue) > 0) return;
        }
        log.warn("[Gift] 主播收益更新失败(乐观锁超限): streamerId={}", streamerId);
    }

    private GiftRecord buildRecord(SendGiftRequest req, LiveRoom room, Gift gift,
                                    Long senderId, long cost, String idempotentKey) {
        GiftRecord r = new GiftRecord();
        r.setRoomId(req.getRoomId());
        r.setSenderId(senderId);
        r.setStreamerId(room.getStreamerId());
        r.setGiftId(req.getGiftId());
        r.setGiftCount(req.getCount());
        r.setCoinAmount(cost);
        r.setIdempotentKey(idempotentKey);
        r.setStatus("SUCCESS");
        r.setCreatedAt(LocalDateTime.now());
        return r;
    }

    /** 熔断降级 */
    @SuppressWarnings("unused")
    private GiftRecord sendGiftFallback(Long senderId, SendGiftRequest req, Throwable t) {
        log.error("[Gift][Fallback] 熔断器开启: {}", t.getMessage());
        throw new BusinessException(503, "礼物服务暂时不可用");
    }
}
