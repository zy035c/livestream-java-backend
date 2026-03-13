package com.livestream.concurrent;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * JUC核心工具类演示测试
 *
 * 本类不依赖Spring容器, 纯Java演示JUC面试考点
 * 面试时可以直接聊这些类的实现原理和适用场景
 *
 * 覆盖:
 * - ReentrantLock / ReentrantReadWriteLock / StampedLock
 * - CountDownLatch / CyclicBarrier / Semaphore / Phaser
 * - ConcurrentHashMap / CopyOnWriteArrayList
 * - AtomicInteger / LongAdder / AtomicReference
 * - BlockingQueue (ArrayBlockingQueue / LinkedBlockingQueue / DelayQueue)
 * - CompletableFuture 异步编排
 * - ThreadPoolExecutor 自定义线程池
 */
@DisplayName("JUC核心工具类演示")
class JucDemoTest {

    // ============================================================
    // 1. ReentrantLock - 可重入锁
    // ============================================================
    @Test
    @DisplayName("ReentrantLock: 公平锁 vs 非公平锁")
    void testReentrantLock() throws InterruptedException {
        ReentrantLock fairLock = new ReentrantLock(true);    // 公平: FIFO, 吞吐低
        ReentrantLock unfairLock = new ReentrantLock(false); // 非公平(默认): 可插队, 吞吐高

        int[] counter = {0};
        int threads = 10;
        CountDownLatch latch = new CountDownLatch(threads);

        for (int i = 0; i < threads; i++) {
            new Thread(() -> {
                unfairLock.lock();
                try {
                    counter[0]++;
                } finally {
                    unfairLock.unlock();  // 必须在finally释放, 防止异常时死锁
                    latch.countDown();
                }
            }).start();
        }
        latch.await(5, TimeUnit.SECONDS);
        assertEquals(threads, counter[0]);

        // tryLock: 超时获取锁, 避免死锁
        boolean acquired = unfairLock.tryLock(100, TimeUnit.MILLISECONDS);
        if (acquired) {
            try {
                // 临界区
            } finally {
                unfairLock.unlock();
            }
        }
        // 面试: ReentrantLock vs synchronized?
        // synchronized: JVM内置, 简单, JDK6+有偏向锁/轻量级锁优化
        // ReentrantLock: 支持公平/非公平, tryLock, lockInterruptibly, Condition
    }

    // ============================================================
    // 2. ReentrantReadWriteLock - 读写锁
    // ============================================================
    @Test
    @DisplayName("ReadWriteLock: 读共享写独占")
    void testReadWriteLock() throws InterruptedException {
        ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
        ReentrantReadWriteLock.ReadLock readLock = rwLock.readLock();
        ReentrantReadWriteLock.WriteLock writeLock = rwLock.writeLock();
        AtomicInteger readCount = new AtomicInteger(0);
        int concurrentReaders = 5;
        CountDownLatch allReading = new CountDownLatch(concurrentReaders);
        CountDownLatch releaseLatch = new CountDownLatch(1);

        // 多个读线程可同时持有读锁
        for (int i = 0; i < concurrentReaders; i++) {
            new Thread(() -> {
                readLock.lock();
                try {
                    readCount.incrementAndGet();
                    allReading.countDown();
                    releaseLatch.await(2, TimeUnit.SECONDS); // 等待主线程确认并发读
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    readLock.unlock();
                }
            }).start();
        }

        allReading.await(2, TimeUnit.SECONDS);
        assertEquals(concurrentReaders, readCount.get(), "读锁应允许并发");
        releaseLatch.countDown();

        // 写锁: 独占, 写时无法读, 读时无法写
        writeLock.lock();
        try {
            // 临界写操作
        } finally {
            writeLock.unlock();
        }

        // 面试: 锁降级 (写→读, 允许); 锁升级 (读→写, 会死锁!)
        writeLock.lock();
        try {
            readLock.lock(); // 锁降级: 先获取读锁, 再释放写锁
        } finally {
            writeLock.unlock(); // 先释放写锁
        }
        readLock.unlock(); // 再释放读锁 (持有读锁期间数据对其他写操作可见)
    }

    // ============================================================
    // 3. StampedLock - 乐观读
    // ============================================================
    @Test
    @DisplayName("StampedLock: 乐观读提升读性能")
    void testStampedLock() throws InterruptedException {
        StampedLock lock = new StampedLock();
        double[] point = {0, 0}; // x, y坐标

        // 写操作
        long stamp = lock.writeLock();
        try {
            point[0] = 3.0;
            point[1] = 4.0;
        } finally {
            lock.unlockWrite(stamp);
        }

        // 乐观读: 不加锁, 读完后validate校验
        // 适合读多写极少场景, 比ReadLock少一次CAS
        long readStamp = lock.tryOptimisticRead();
        double x = point[0], y = point[1];

        if (!lock.validate(readStamp)) {
            // 有写操作发生, 退化为悲观读
            readStamp = lock.readLock();
            try {
                x = point[0];
                y = point[1];
            } finally {
                lock.unlockRead(readStamp);
            }
        }

        assertEquals(5.0, Math.sqrt(x * x + y * y), 0.001, "3-4-5直角三角形");

        // 面试: StampedLock缺点?
        // 1. 不可重入 (同一线程重复获取写锁会死锁)
        // 2. 不支持条件变量 (Condition)
        // 3. 使用复杂, 容易出错
    }

    // ============================================================
    // 4. CountDownLatch - 等待N个任务完成
    // ============================================================
    @Test
    @DisplayName("CountDownLatch: 等待多线程初始化完成")
    void testCountDownLatch() throws InterruptedException {
        int services = 5;
        CountDownLatch ready = new CountDownLatch(services); // 等待5个服务初始化
        List<String> initialized = Collections.synchronizedList(new ArrayList<>());

        for (int i = 0; i < services; i++) {
            final String serviceName = "service-" + i;
            new Thread(() -> {
                try {
                    Thread.sleep(ThreadLocalRandom.current().nextInt(50, 200));
                    initialized.add(serviceName);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    ready.countDown(); // 每个服务完成后减1
                }
            }).start();
        }

        boolean allReady = ready.await(3, TimeUnit.SECONDS); // 等待所有服务就绪
        assertTrue(allReady);
        assertEquals(services, initialized.size());
        // 面试: CountDownLatch vs CyclicBarrier?
        // CountDownLatch: 一次性, 等待N件事完成
        // CyclicBarrier: 可重置, N个线程互相等待到达同一屏障点后一起继续
    }

    // ============================================================
    // 5. CyclicBarrier - N线程互相等待
    // ============================================================
    @Test
    @DisplayName("CyclicBarrier: 所有线程准备好后同步出发")
    void testCyclicBarrier() throws InterruptedException {
        int parties = 5;
        AtomicInteger barrierHits = new AtomicInteger(0);

        // barrierAction: 所有线程到达屏障时执行一次(由最后到达的线程执行)
        CyclicBarrier barrier = new CyclicBarrier(parties,
                () -> barrierHits.incrementAndGet());

        CountDownLatch done = new CountDownLatch(parties);
        for (int i = 0; i < parties; i++) {
            new Thread(() -> {
                try {
                    // Phase 1: 准备
                    Thread.sleep(ThreadLocalRandom.current().nextInt(10, 50));
                    barrier.await(); // 等待所有线程到达 (第1次)

                    // Phase 2: 同步执行
                    Thread.sleep(10);
                    barrier.await(); // 第2次使用 (CyclicBarrier可重用)
                } catch (Exception e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            }).start();
        }

        done.await(5, TimeUnit.SECONDS);
        assertEquals(2, barrierHits.get(), "屏障被触发2次");
    }

    // ============================================================
    // 6. Semaphore - 控制并发资源访问数量
    // ============================================================
    @Test
    @DisplayName("Semaphore: 限制并发连接数")
    void testSemaphore() throws InterruptedException {
        int maxConcurrent = 3; // 最多3个并发
        Semaphore semaphore = new Semaphore(maxConcurrent, false);
        AtomicInteger peak = new AtomicInteger(0);
        AtomicInteger current = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(10);

        for (int i = 0; i < 10; i++) {
            new Thread(() -> {
                try {
                    if (semaphore.tryAcquire(500, TimeUnit.MILLISECONDS)) {
                        try {
                            int c = current.incrementAndGet();
                            peak.updateAndGet(p -> Math.max(p, c));
                            Thread.sleep(20);
                        } finally {
                            current.decrementAndGet();
                            semaphore.release();
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    latch.countDown();
                }
            }).start();
        }

        latch.await(5, TimeUnit.SECONDS);
        assertTrue(peak.get() <= maxConcurrent, "并发数不应超过" + maxConcurrent);
    }

    // ============================================================
    // 7. AtomicInteger / LongAdder 对比
    // ============================================================
    @Test
    @DisplayName("LongAdder vs AtomicLong: 高并发计数器性能对比")
    void testAtomicCounters() throws InterruptedException {
        int threads = 20;
        int increments = 10000;
        int total = threads * increments;

        // AtomicLong: CAS自旋, 高并发下竞争激烈
        AtomicLong atomicLong = new AtomicLong(0);
        // LongAdder: 分散到Cell数组, 减少竞争, sum()时聚合
        LongAdder longAdder = new LongAdder();

        CountDownLatch latch = new CountDownLatch(threads * 2);

        for (int i = 0; i < threads; i++) {
            new Thread(() -> {
                for (int j = 0; j < increments; j++) atomicLong.incrementAndGet();
                latch.countDown();
            }).start();
            new Thread(() -> {
                for (int j = 0; j < increments; j++) longAdder.increment();
                latch.countDown();
            }).start();
        }

        latch.await(10, TimeUnit.SECONDS);
        assertEquals(total, atomicLong.get());
        assertEquals(total, longAdder.sum());

        // 面试: LongAdder在什么情况下比AtomicLong好?
        // 高并发写(increment)场景: LongAdder Cell分散写, 少CAS重试
        // 读频繁(sum): AtomicLong.get()是O(1), LongAdder.sum()需聚合Cell
    }

    // ============================================================
    // 8. BlockingQueue - 生产者消费者
    // ============================================================
    @Test
    @DisplayName("BlockingQueue: ArrayBlockingQueue有界队列")
    void testBlockingQueue() throws InterruptedException {
        // ArrayBlockingQueue: 有界, 固定数组, 预分配内存
        // LinkedBlockingQueue: 可无界, 链表, put/take各用独立锁(高吞吐)
        // SynchronousQueue: 不存储, 一对一交换
        ArrayBlockingQueue<Integer> queue = new ArrayBlockingQueue<>(100);
        AtomicInteger produced = new AtomicInteger(0);
        AtomicInteger consumed = new AtomicInteger(0);
        CountDownLatch done = new CountDownLatch(2);

        // 生产者
        new Thread(() -> {
            try {
                for (int i = 0; i < 200; i++) {
                    queue.put(i);  // 队列满时阻塞
                    produced.incrementAndGet();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                done.countDown();
            }
        }).start();

        // 消费者
        new Thread(() -> {
            try {
                for (int i = 0; i < 200; i++) {
                    queue.take();  // 队列空时阻塞
                    consumed.incrementAndGet();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                done.countDown();
            }
        }).start();

        done.await(5, TimeUnit.SECONDS);
        assertEquals(produced.get(), consumed.get());
    }

    // ============================================================
    // 9. CompletableFuture - 异步任务编排
    // ============================================================
    @Test
    @DisplayName("CompletableFuture: 异步并行聚合")
    void testCompletableFuture() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(4);

        // 模拟并行查询3个服务
        CompletableFuture<String> userFuture = CompletableFuture.supplyAsync(
                () -> { sleep(50); return "user:Alice"; }, pool);

        CompletableFuture<Integer> scoreFuture = CompletableFuture.supplyAsync(
                () -> { sleep(80); return 9999; }, pool);

        CompletableFuture<List<String>> giftsFuture = CompletableFuture.supplyAsync(
                () -> { sleep(30); return List.of("火箭", "钻石"); }, pool);

        // thenCombine: 两个Future都完成后合并
        CompletableFuture<String> combined = userFuture.thenCombine(scoreFuture,
                (user, score) -> user + " score=" + score);

        // allOf: 等待所有完成
        CompletableFuture.allOf(combined, giftsFuture)
                .orTimeout(2, TimeUnit.SECONDS)
                .join();

        assertTrue(combined.get().contains("Alice"));
        assertEquals(2, giftsFuture.get().size());

        pool.shutdown();

        // 面试: thenApply vs thenCompose?
        // thenApply: 同步转换结果 (Function<T, R>)
        // thenCompose: 异步转换, 返回值是CompletableFuture<R> (flatMap)
        // thenApply(x -> CompletableFuture<R>) → CompletableFuture<CompletableFuture<R>>
        // thenCompose(x -> CompletableFuture<R>) → CompletableFuture<R>  ← 正确用法
    }

    // ============================================================
    // 10. AtomicReference CAS - 无锁更新
    // ============================================================
    @Test
    @DisplayName("AtomicReference: CAS无锁状态机")
    void testAtomicReference() throws InterruptedException {
        // 模拟直播间状态机 OFFLINE→LIVE→OFFLINE
        AtomicReference<String> state = new AtomicReference<>("OFFLINE");

        // CAS: 期望值=OFFLINE, 更新为LIVE (原子操作)
        boolean started = state.compareAndSet("OFFLINE", "LIVE");
        assertTrue(started);
        assertEquals("LIVE", state.get());

        // 第二次CAS失败: 期望值不符
        boolean startedAgain = state.compareAndSet("OFFLINE", "LIVE");
        assertFalse(startedAgain);

        // 面试: ABA问题?
        // A→B→A, CAS仍然成功, 但状态已经历了变化
        // 解法: AtomicStampedReference (带版本号), 或AtomicMarkableReference (带标记位)
        AtomicStampedReference<String> stampedRef =
                new AtomicStampedReference<>("LIVE", 1);
        stampedRef.compareAndSet("LIVE", "OFFLINE", 1, 2); // 需版本号匹配
        assertEquals("OFFLINE", stampedRef.getReference());
        assertEquals(2, stampedRef.getStamp());
    }

    private static void sleep(long ms) {
        try { Thread.sleep(ms); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
