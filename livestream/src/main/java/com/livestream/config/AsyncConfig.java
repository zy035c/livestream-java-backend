package com.livestream.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.aop.interceptor.AsyncUncaughtExceptionHandler;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.AsyncConfigurer;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.concurrent.Executor;

/**
 * @Async 异步配置
 *
 * 面试考点:
 * 1. @Async默认使用SimpleAsyncTaskExecutor (每次新建线程, 无复用)
 *    -> 必须自定义线程池, 否则生产容易OOM
 * 2. AsyncUncaughtExceptionHandler: @Async方法不能通过try-catch捕获异常
 *    -> 需注册全局异步异常处理器
 * 3. @Async失效场景: 同类内部调用(无法经过AOP代理), 非public方法
 */
@Slf4j
@Configuration
public class AsyncConfig implements AsyncConfigurer {

    private final ThreadPoolTaskExecutor asyncTaskExecutor;

    public AsyncConfig(@Qualifier("asyncTaskExecutor") ThreadPoolTaskExecutor executor) {
        this.asyncTaskExecutor = executor;
    }

    @Override
    public Executor getAsyncExecutor() {
        return asyncTaskExecutor;
    }

    /**
     * 面试: @Async方法抛出的异常如何处理?
     * 答: 通过AsyncUncaughtExceptionHandler, 默认只打日志
     */
    @Override
    public AsyncUncaughtExceptionHandler getAsyncUncaughtExceptionHandler() {
        return new AsyncUncaughtExceptionHandler() {
            @Override
            public void handleUncaughtException(Throwable ex, Method method, Object... params) {
                log.error("[Async] 异步任务未捕获异常: method={}, params={}, error={}",
                        method.getName(), Arrays.toString(params), ex.getMessage(), ex);
                // 实际生产: 发告警通知
            }
        };
    }
}
