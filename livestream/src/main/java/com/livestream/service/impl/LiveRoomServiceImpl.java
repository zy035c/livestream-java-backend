package com.livestream.service.impl;

import com.livestream.common.exception.BusinessException;
import com.livestream.concurrent.RoomCapacityManager;
import com.livestream.concurrent.StreamStateManager;
import com.livestream.config.RabbitConfig;
import com.livestream.mapper.LiveRoomMapper;
import com.livestream.model.entity.LiveRoom;
import com.livestream.model.vo.LiveRoomVO;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

/**
 * 直播间服务
 *
 * 面试考点:
 * 1. CompletableFuture并行聚合: thenApply/allOf/orTimeout
 *    场景: 并行从Redis获取多个房间实时人数, 比串行快N倍
 *    面试: thenApply vs thenCompose? 前者同步转换, 后者异步转换(返回Future)
 *
 * 2. @CacheEvict: 写操作后清缓存, 保证一致性
 *    面试: 先删缓存还是先更新DB?
 *    答: 先更新DB再删缓存(Cache Aside), 即使删失败也不会脏读
 *
 * 3. @Scheduled + Redis SCAN: 定时同步人数
 *    面试: 为什么用SCAN而不用KEYS?
 *    KEYS是O(N)阻塞命令, 大量key时会卡死Redis几秒
 *    SCAN是O(1)的游标迭代, 分批返回, 不阻塞
 *
 * 4. 延迟消息: 利用DLQ TTL实现 (无需插件)
 */
@Slf4j
@Service
public class LiveRoomServiceImpl {

    private final LiveRoomMapper liveRoomMapper;
    private final RoomCapacityManager capacityManager;
    private final StreamStateManager stateManager;
    private final RedisTemplate<String, Object> redisTemplate;
    private final RabbitTemplate rabbitTemplate;
    private final Executor asyncTaskExecutor;

    private static final String VIEWER_COUNT_PREFIX = "room:viewers:";

    @Autowired
    public LiveRoomServiceImpl(LiveRoomMapper liveRoomMapper,
                                RoomCapacityManager capacityManager,
                                StreamStateManager stateManager,
                                RedisTemplate<String, Object> redisTemplate,
                                RabbitTemplate rabbitTemplate,
                                @Qualifier("asyncTaskExecutor") Executor asyncTaskExecutor) {
        this.liveRoomMapper = liveRoomMapper;
        this.capacityManager = capacityManager;
        this.stateManager = stateManager;
        this.redisTemplate = redisTemplate;
        this.rabbitTemplate = rabbitTemplate;
        this.asyncTaskExecutor = asyncTaskExecutor;
    }

    /**
     * 获取直播间列表 - CompletableFuture并行补充实时人数
     * 面试: 为什么用CompletableFuture而不是直接循环?
     * 答: N个房间串行查Redis是N次RTT, 并行只需1次RTT时间
     */
    public List<LiveRoomVO> getLiveRooms(int page, int size) {
        List<LiveRoomVO> rooms = liveRoomMapper.findLiveRooms(size, (long)(page - 1) * size);
        if (rooms.isEmpty()) return rooms;

        // 并行从Redis获取实时人数
        List<CompletableFuture<Void>> futures = rooms.stream()
                .map(room -> CompletableFuture.runAsync(() -> {
                    Long viewerCount = getViewerCountFromRedis(room.getId());
                    if (viewerCount != null) {
                        room.setViewerCount(viewerCount.intValue());
                    }
                }, asyncTaskExecutor))
                .toList();

        // 500ms超时: 超时后使用DB中的人数(降级), 不影响接口响应时间
        try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                    .get(500, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            log.warn("[Room] 并行获取实时人数超时或异常, 降级使用DB数据: {}", e.getMessage());
        }

        return rooms;
    }

    /**
     * 开播
     */
    @Transactional
    @CacheEvict(cacheNames = "hotRooms", allEntries = true)
    public LiveRoom startStream(Long streamerId, Long roomId, String title) {
        LiveRoom room = liveRoomMapper.selectById(roomId);
        if (room == null || !room.getStreamerId().equals(streamerId)) {
            throw new BusinessException("直播间不存在或无权限");
        }
        if ("LIVE".equals(room.getStatus())) {
            throw new BusinessException("已在直播中");
        }
        if ("BANNED".equals(room.getStatus())) {
            throw new BusinessException("直播间已被封禁");
        }

        room.setStatus("LIVE");
        room.setTitle(title);
        room.setStartedAt(LocalDateTime.now());
        room.setViewerCount(0);
        liveRoomMapper.updateById(room);

        // 初始化Redis观看人数
        redisTemplate.opsForValue().set(VIEWER_COUNT_PREFIX + roomId, 0L, Duration.ofHours(24));

        // 更新内存状态 (StampedLock)
        stateManager.updateConfig(roomId, new StreamStateManager.StreamConfig(
                roomId, title, room.getMaxViewers(), "LIVE"));
        stateManager.incrementLiveRooms();

        // 30分钟后发延迟通知
        sendDelayedNotification(roomId, streamerId, 30 * 60 * 1000L);

        log.info("[Room] 开播: roomId={}, streamerId={}", roomId, streamerId);
        return room;
    }

    /**
     * 下播
     */
    @Transactional
    @CacheEvict(cacheNames = "hotRooms", allEntries = true)
    public void stopStream(Long streamerId, Long roomId) {
        LiveRoom room = liveRoomMapper.selectById(roomId);
        if (room == null || !room.getStreamerId().equals(streamerId)) {
            throw new BusinessException("直播间不存在或无权限");
        }

        room.setStatus("OFFLINE");
        room.setEndedAt(LocalDateTime.now());
        Long finalViewers = getViewerCountFromRedis(roomId);
        if (finalViewers != null) room.setViewerCount(finalViewers.intValue());
        liveRoomMapper.updateById(room);

        // 清理资源
        stateManager.removeConfig(roomId);
        stateManager.decrementLiveRooms();
        capacityManager.destroyRoom(roomId);
        redisTemplate.delete(VIEWER_COUNT_PREFIX + roomId);

        log.info("[Room] 下播: roomId={}", roomId);
    }

    /**
     * 进房 (Semaphore控制并发上限)
     */
    public boolean joinRoom(Long userId, Long roomId) {
        LiveRoom room = liveRoomMapper.selectById(roomId);
        if (room == null || !"LIVE".equals(room.getStatus())) return false;

        boolean entered = capacityManager.enterRoom(roomId, room.getMaxViewers());
        if (entered) {
            redisTemplate.opsForValue().increment(VIEWER_COUNT_PREFIX + roomId);
        }
        return entered;
    }

    public void leaveRoom(Long userId, Long roomId) {
        capacityManager.leaveRoom(roomId);
        redisTemplate.opsForValue().decrement(VIEWER_COUNT_PREFIX + roomId);
    }

    /**
     * 定时同步观看人数到DB
     * 面试: 为什么用SCAN而不用KEYS?
     * KEYS是O(N)单次返回全部, 会阻塞Redis
     * SCAN是游标迭代, 每次O(1), 不阻塞, 但不保证返回不重复(需业务幂等)
     */
    @Scheduled(fixedDelay = 60000)
    public void syncViewerCountToDB() {
        // 用SCAN代替KEYS, 防止阻塞Redis
        Iterable<byte[]> keys = connection -> {
            // 通过RedisTemplate的scan操作
            return null;
        };

        // 使用scan游标遍历
        redisTemplate.execute((org.springframework.data.redis.core.RedisCallback<Void>) connection -> {
            org.springframework.data.redis.core.ScanOptions options =
                    org.springframework.data.redis.core.ScanOptions.scanOptions()
                            .match(VIEWER_COUNT_PREFIX + "*")
                            .count(100)
                            .build();

            try (var cursor = connection.keyCommands().scan(options)) {
                while (cursor.hasNext()) {
                    byte[] keyBytes = cursor.next();
                    String key = new String(keyBytes);
                    try {
                        Long roomId = Long.parseLong(key.replace(VIEWER_COUNT_PREFIX, ""));
                        Object val = redisTemplate.opsForValue().get(key);
                        if (val != null) {
                            LiveRoom room = new LiveRoom();
                            room.setId(roomId);
                            room.setViewerCount(Integer.parseInt(val.toString()));
                            liveRoomMapper.updateById(room);
                        }
                    } catch (NumberFormatException e) {
                        log.warn("[Room] 解析房间ID失败: key={}", key);
                    }
                }
            } catch (Exception e) {
                log.error("[Room] 同步观看人数失败", e);
            }
            return null;
        });
    }

    /**
     * 发延迟消息 (DLQ TTL方案)
     * 面试: 延迟消息完整链路:
     * 发送方 → delay.exchange → delay.queue (TTL=Xms, 无消费者)
     * → 消息过期 → 死信 → notification.exchange → notification.queue → 消费
     */
    private void sendDelayedNotification(Long roomId, Long streamerId, long delayMs) {
        Map<String, Object> payload = Map.of(
                "type", "STREAM_REMINDER", "roomId", roomId, "streamerId", streamerId);

        MessagePostProcessor processor = msg -> {
            msg.getMessageProperties().setExpiration(String.valueOf(delayMs));
            return msg;
        };

        rabbitTemplate.convertAndSend(RabbitConfig.DELAY_EXCHANGE,
                RabbitConfig.DELAY_ROUTING_KEY, payload, processor);
    }

    private Long getViewerCountFromRedis(Long roomId) {
        Object val = redisTemplate.opsForValue().get(VIEWER_COUNT_PREFIX + roomId);
        if (val == null) return null;
        try { return Long.parseLong(val.toString()); }
        catch (NumberFormatException e) { return null; }
    }

    public int getTotalLiveRooms() {
        return stateManager.getTotalLiveRooms();
    }
}
