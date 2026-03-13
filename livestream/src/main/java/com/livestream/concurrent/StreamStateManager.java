package com.livestream.concurrent;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.concurrent.locks.StampedLock;

/**
 * 直播状态管理器
 *
 * 面试考点:
 * 1. ReentrantReadWriteLock (读写锁):
 *    - 读锁共享: 多个线程可同时持有读锁
 *    - 写锁独占: 写锁与读锁/写锁互斥
 *    - 适用于读多写少场景(如房间配置)
 *    - 注意: 读锁升级为写锁会死锁! 必须先释放读锁
 *
 * 2. StampedLock (JDK8+, 更高性能的读写锁):
 *    - 乐观读: 不加锁读取, 读完校验stamp是否被写操作修改
 *    - 比ReadWriteLock性能更好 (无锁竞争时)
 *    - 缺点: 不可重入, 不支持条件变量
 *
 * 3. 锁的选择原则:
 *    synchronized < ReentrantLock < ReadWriteLock < StampedLock (性能递增)
 *    但复杂度和出错风险也递增
 */
@Slf4j
@Component
public class StreamStateManager {

    /** 使用StampedLock管理房间配置的高并发读取 */
    private final ConcurrentHashMap<Long, StreamConfig> roomConfigs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, StampedLock> configLocks = new ConcurrentHashMap<>();

    /** 使用ReentrantReadWriteLock演示读写锁 */
    private final ReentrantReadWriteLock globalStateLock = new ReentrantReadWriteLock(true); // 公平锁
    private volatile int totalLiveRooms = 0;

    /**
     * 乐观读: 先尝试不加锁读取, 再校验是否被并发写入修改
     * 面试: 乐观读什么情况下会退化为悲观读?
     * 答: 当validate()失败时 (有写操作发生), 需要重新获取悲观读锁
     */
    public StreamConfig getConfig(Long roomId) {
        StampedLock lock = configLocks.computeIfAbsent(roomId, id -> new StampedLock());

        // 1. 尝试乐观读 (不加锁)
        long stamp = lock.tryOptimisticRead();
        StreamConfig config = roomConfigs.get(roomId);

        // 2. 校验在读取过程中是否有写操作
        if (!lock.validate(stamp)) {
            // 3. 乐观读失败, 退化为悲观读锁
            stamp = lock.readLock();
            try {
                config = roomConfigs.get(roomId);
            } finally {
                lock.unlockRead(stamp);
            }
        }
        return config;
    }

    /**
     * 写入配置 - 独占写锁
     */
    public void updateConfig(Long roomId, StreamConfig newConfig) {
        StampedLock lock = configLocks.computeIfAbsent(roomId, id -> new StampedLock());
        long stamp = lock.writeLock();
        try {
            roomConfigs.put(roomId, newConfig);
        } finally {
            lock.unlockWrite(stamp);
        }
    }

    /**
     * 读写锁演示: 更新全局直播间计数
     * 写操作: 开播/下播时更新
     */
    public void incrementLiveRooms() {
        globalStateLock.writeLock().lock();
        try {
            totalLiveRooms++;
        } finally {
            globalStateLock.writeLock().unlock();
        }
    }

    public void decrementLiveRooms() {
        globalStateLock.writeLock().lock();
        try {
            totalLiveRooms = Math.max(0, totalLiveRooms - 1);
        } finally {
            globalStateLock.writeLock().unlock();
        }
    }

    /** 读操作: 允许并发读取 */
    public int getTotalLiveRooms() {
        globalStateLock.readLock().lock();
        try {
            return totalLiveRooms;
        } finally {
            globalStateLock.readLock().unlock();
        }
    }

    public void removeConfig(Long roomId) {
        configLocks.remove(roomId);
        roomConfigs.remove(roomId);
    }

    public record StreamConfig(Long roomId, String title, int maxViewers, String status) {}
}
