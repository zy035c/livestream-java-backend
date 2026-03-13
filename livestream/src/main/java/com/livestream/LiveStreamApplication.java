package com.livestream;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * LiveStream Pro - 高并发直播互动平台
 *
 * 技术亮点:
 * - JUC: ThreadPoolExecutor/ReentrantLock/ReadWriteLock/Semaphore/CountDownLatch/CompletableFuture
 * - Redis: BloomFilter/分布式锁/令牌桶限流/Sorted Set排行榜/Pub-Sub
 * - MySQL: 乐观锁/悲观锁/分区表/HikariCP/复合索引
 * - RabbitMQ: 死信队列/延迟消息/手动ACK/幂等消费
 * - 高并发: SSE视频流/WebSocket弹幕/熔断器/多级缓存
 */
@SpringBootApplication
@EnableCaching
@EnableAsync
@EnableScheduling
public class LiveStreamApplication {
    public static void main(String[] args) {
        SpringApplication.run(LiveStreamApplication.class, args);
    }
}
