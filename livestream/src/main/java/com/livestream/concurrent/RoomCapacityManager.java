package com.livestream.concurrent;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.LongAdder;

/**
 * 直播间容量管理器
 *
 * 面试考点:
 * 1. Semaphore: 控制同时访问资源的线程数
 *    - acquire(): 获取许可, 无许可则阻塞
 *    - tryAcquire(): 非阻塞尝试, 失败立即返回false (本项目使用)
 *    - release(): 释放许可
 *    - 公平 vs 非公平: 非公平(默认)吞吐更高
 *
 * 2. ConcurrentHashMap: 线程安全的HashMap
 *    - JDK8+: 分段锁改为CAS + synchronized锁桶
 *    - size()不精确 -> 用LongAdder统计
 *    - computeIfAbsent() 原子初始化
 *
 * 3. LongAdder vs AtomicLong:
 *    - AtomicLong: CAS自旋, 高并发下竞争激烈
 *    - LongAdder: 分散到Cell数组, 减少竞争, sum()时汇总
 *    - 高并发写场景用LongAdder更优
 *
 * 4. 为什么不直接用synchronized?
 *    答: synchronized锁粒度粗, 不支持公平性, 无法tryLock
 */
@Slf4j
@Component
public class RoomCapacityManager {

    @Value("${livestream.room.max-viewers-per-room:50000}")
    private int defaultMaxViewers;

    /** 每个直播间的Semaphore, 控制并发观看人数 */
    private final ConcurrentHashMap<Long, Semaphore> roomSemaphores = new ConcurrentHashMap<>();

    /** 每个直播间的精确人数计数器 (LongAdder适合高并发自增) */
    private final ConcurrentHashMap<Long, LongAdder> viewerCounters = new ConcurrentHashMap<>();

    /**
     * 用户进入直播间
     * @return true=成功进入; false=房间已满
     */
    public boolean enterRoom(Long roomId, int maxViewers) {
        Semaphore semaphore = roomSemaphores.computeIfAbsent(roomId,
                id -> new Semaphore(maxViewers, false));  // 非公平: 更高吞吐

        boolean acquired = semaphore.tryAcquire();
        if (acquired) {
            viewerCounters.computeIfAbsent(roomId, id -> new LongAdder()).increment();
            log.debug("[RoomCapacity] 用户进入房间 {}, 当前人数: {}", roomId, getViewerCount(roomId));
        } else {
            log.warn("[RoomCapacity] 房间 {} 已满 ({}人), 拒绝进入", roomId, maxViewers);
        }
        return acquired;
    }

    /**
     * 用户离开直播间 - 释放Semaphore许可
     */
    public void leaveRoom(Long roomId) {
        Semaphore semaphore = roomSemaphores.get(roomId);
        if (semaphore != null) {
            semaphore.release();
        }
        LongAdder counter = viewerCounters.get(roomId);
        if (counter != null) {
            counter.decrement();
        }
    }

    /**
     * 获取当前观看人数
     * 面试: LongAdder.sum()在并发下不精确(近似值), 适合统计场景
     */
    public long getViewerCount(Long roomId) {
        LongAdder counter = viewerCounters.get(roomId);
        return counter == null ? 0 : Math.max(0, counter.sum());
    }

    /**
     * 销毁直播间 (主播下播后清理资源)
     */
    public void destroyRoom(Long roomId) {
        roomSemaphores.remove(roomId);
        viewerCounters.remove(roomId);
        log.info("[RoomCapacity] 房间 {} 已销毁", roomId);
    }

    /**
     * 获取所有活跃房间数
     */
    public int getActiveRoomCount() {
        return roomSemaphores.size();
    }
}
