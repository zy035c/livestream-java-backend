package com.livestream.metrics;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.livestream.cache.BloomFilterService;
import com.livestream.mapper.UserMapper;
import com.livestream.model.entity.User;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 启动时数据初始化
 *
 * 面试考点:
 * 1. ApplicationRunner vs CommandLineRunner:
 *    都在Spring容器初始化完成后执行, ApplicationRunner接收ApplicationArguments更规范
 *
 * 2. CountDownLatch用途:
 *    - 等待N个并发任务全部完成 (本场景: 分批并发写BloomFilter)
 *    - 与CyclicBarrier区别: CountDownLatch一次性用完, CyclicBarrier可重置
 *
 * 3. BloomFilter预热:
 *    启动时将DB中所有用户ID加入BloomFilter, 之后查询不存在的用户直接被过滤
 *    注意: 如果服务重启, BloomFilter持久化在Redis中, 无需重新加载
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DataInitializer implements ApplicationRunner {

    private final UserMapper userMapper;
    private final BloomFilterService bloomFilterService;

    @Override
    public void run(ApplicationArguments args) throws Exception {
        initBloomFilter();
    }

    /**
     * 并发初始化BloomFilter: 将DB中所有用户ID写入
     * 使用CountDownLatch等待所有批次完成
     */
    private void initBloomFilter() throws InterruptedException {
        log.info("[Init] 开始初始化BloomFilter...");

        // 如果BloomFilter已有数据(服务重启), 跳过
        if (bloomFilterService.userCount() > 0) {
            log.info("[Init] BloomFilter已存在数据({} 条), 跳过初始化",
                    bloomFilterService.userCount());
            return;
        }

        List<User> users = userMapper.selectList(
                new LambdaQueryWrapper<User>().select(User::getId));

        if (users.isEmpty()) {
            log.info("[Init] 无用户数据, 跳过BloomFilter初始化");
            return;
        }

        int batchSize = 1000;
        int threadCount = Math.min(4, (users.size() / batchSize) + 1);
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        AtomicInteger processed = new AtomicInteger(0);

        // 将用户列表分批并发写入BloomFilter
        int perThread = (users.size() + threadCount - 1) / threadCount;
        for (int t = 0; t < threadCount; t++) {
            final int start = t * perThread;
            final int end = Math.min(start + perThread, users.size());
            executor.submit(() -> {
                try {
                    for (int i = start; i < end; i++) {
                        bloomFilterService.addUser(users.get(i).getId());
                        processed.incrementAndGet();
                    }
                } finally {
                    latch.countDown();  // 无论成功失败都要countDown, 防止主线程永久阻塞
                }
            });
        }

        latch.await();  // 等待所有批次完成
        executor.shutdown();

        log.info("[Init] BloomFilter初始化完成: {} 条用户ID已写入", processed.get());
    }
}
