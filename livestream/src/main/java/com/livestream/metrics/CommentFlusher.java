package com.livestream.metrics;

import com.livestream.service.impl.CommentServiceImpl;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 弹幕批量写入定时任务
 * 面试: 为什么不直接在发送弹幕时写DB?
 * 答: 弹幕是高频写入场景(每秒可能数百条), 逐条写DB会造成大量小事务,
 *     批量写可以合并IO, 显著提升吞吐量
 *     代价: 服务重启时内存队列中未刷盘的弹幕会丢失(可接受)
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class CommentFlusher {

    private final CommentServiceImpl commentService;

    /** 每500ms批量写一次弹幕 */
    @Scheduled(fixedDelay = 500)
    public void flush() {
        commentService.flushComments();
    }
}
