package com.livestream.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 自定义线程池配置
 *
 * 面试考点:
 * 1. ThreadPoolExecutor七大参数: corePoolSize/maximumPoolSize/keepAliveTime/unit/workQueue/threadFactory/rejectedHandler
 * 2. 拒绝策略: AbortPolicy(默认)/CallerRunsPolicy/DiscardPolicy/DiscardOldestPolicy
 * 3. 线程池监控: beforeExecute/afterExecute钩子
 * 4. 核心数经验公式: CPU密集型=N+1, IO密集型=2N
 */
@Slf4j
@Configuration
public class ThreadPoolConfig {

    /**
     * 通用异步任务线程池 (IO密集型)
     * 面试: 为什么不用Executors.newFixedThreadPool?
     * 答: newFixedThreadPool使用无界LinkedBlockingQueue, 可能OOM
     */
    @Bean("asyncTaskExecutor")
    public ThreadPoolTaskExecutor asyncTaskExecutor() {
        int cpuCores = Runtime.getRuntime().availableProcessors();
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(cpuCores * 2);
        executor.setMaxPoolSize(cpuCores * 4);
        executor.setQueueCapacity(1000);
        executor.setKeepAliveSeconds(60);
        executor.setThreadNamePrefix("async-task-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(60);
        executor.initialize();
        return executor;
    }

    /**
     * 弹幕处理专用线程池 (高吞吐写入)
     * 使用ArrayBlockingQueue而非LinkedBlockingQueue: 有界+预分配内存
     */
    @Bean("commentExecutor")
    public ExecutorService commentExecutor() {
        int cpuCores = Runtime.getRuntime().availableProcessors();
        return new MonitoredThreadPoolExecutor(
                cpuCores,
                cpuCores * 2,
                30L, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(5000),  // 有界队列, 防OOM
                new NamedThreadFactory("comment-worker"),
                new ThreadPoolExecutor.CallerRunsPolicy()  // 背压: 由调用方执行
        );
    }

    /**
     * 视频流推送线程池 (长连接, 每个SSE一个任务)
     */
    @Bean("videoStreamExecutor")
    public ExecutorService videoStreamExecutor() {
        return new ThreadPoolExecutor(
                50, 200,
                60L, TimeUnit.SECONDS,
                new SynchronousQueue<>(),  // 不排队直接交付或拒绝
                new NamedThreadFactory("video-stream"),
                new ThreadPoolExecutor.AbortPolicy()
        );
    }

    /**
     * 可监控的线程池 - 重写beforeExecute/afterExecute实现性能采集
     * 面试: 如何监控线程池? 如何实现任务超时报警?
     */
    static class MonitoredThreadPoolExecutor extends ThreadPoolExecutor {
        private final ThreadLocal<Long> startTime = new ThreadLocal<>();

        public MonitoredThreadPoolExecutor(int corePoolSize, int maximumPoolSize,
                                           long keepAliveTime, TimeUnit unit,
                                           BlockingQueue<Runnable> workQueue,
                                           ThreadFactory threadFactory,
                                           RejectedExecutionHandler handler) {
            super(corePoolSize, maximumPoolSize, keepAliveTime, unit,
                    workQueue, threadFactory, handler);
        }

        @Override
        protected void beforeExecute(Thread t, Runnable r) {
            super.beforeExecute(t, r);
            startTime.set(System.currentTimeMillis());
        }

        @Override
        protected void afterExecute(Runnable r, Throwable t) {
            long elapsed = System.currentTimeMillis() - startTime.get();
            startTime.remove();
            if (elapsed > 500) {
                log.warn("[ThreadPool] 任务执行耗时过长: {}ms, queue={}, active={}, completed={}",
                        elapsed, getQueue().size(), getActiveCount(), getCompletedTaskCount());
            }
            if (t != null) {
                log.error("[ThreadPool] 任务执行异常", t);
            }
            super.afterExecute(r, t);
        }

        @Override
        protected void terminated() {
            log.info("[ThreadPool] 线程池已关闭, totalCompleted={}", getCompletedTaskCount());
            super.terminated();
        }
    }

    /**
     * 自定义ThreadFactory: 命名线程 + 设置UncaughtExceptionHandler
     */
    static class NamedThreadFactory implements ThreadFactory {
        private final String prefix;
        private final AtomicInteger count = new AtomicInteger(0);

        NamedThreadFactory(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public Thread newThread(Runnable r) {
            Thread t = new Thread(r, prefix + "-" + count.incrementAndGet());
            t.setDaemon(false);
            t.setUncaughtExceptionHandler((thread, ex) ->
                    log.error("[Thread] 未捕获异常, thread={}", thread.getName(), ex));
            return t;
        }
    }
}
