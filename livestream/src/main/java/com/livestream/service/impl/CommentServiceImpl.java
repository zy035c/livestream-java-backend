package com.livestream.service.impl;

import com.livestream.cache.RateLimiterService;
import com.livestream.common.exception.BusinessException;
import com.livestream.mapper.CommentMapper;
import com.livestream.model.dto.CommentRequest;
import com.livestream.model.entity.Comment;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

/**
 * 弹幕服务
 *
 * 面试考点:
 * 1. BlockingQueue: 削峰填谷, 弹幕写DB异步化
 *    - ArrayBlockingQueue vs LinkedBlockingQueue: 前者有界+预分配, 后者无界
 *    - 生产者消费者模式
 * 2. @Async: 异步写DB, 不阻塞WebSocket推送
 * 3. SimpMessagingTemplate: STOMP广播到订阅频道
 * 4. 滑动窗口限流: 防刷弹幕
 * 5. 内容安全过滤(敏感词): 简化演示
 *
 * 高并发弹幕架构:
 * 客户端 -> WebSocket -> 内存BlockingQueue -> 异步线程批量写DB
 *                     -> 立即广播到所有订阅者 (不等DB写完)
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class CommentServiceImpl {

    private final CommentMapper commentMapper;
    private final SimpMessagingTemplate messagingTemplate;
    private final RateLimiterService rateLimiterService;

    /**
     * 弹幕缓冲队列 - 削峰
     * 面试: 为什么用ArrayBlockingQueue?
     * 答: 有界防OOM, 固定大小预分配内存效率高, 超出容量触发背压
     */
    private final BlockingQueue<Comment> commentBuffer = new ArrayBlockingQueue<>(10000);

    /**
     * 批量写DB的定时任务 (由@Scheduled触发, 见CommentFlusher)
     * 面试: 批量写 vs 逐条写? 批量写减少IO次数, 但会丢失部分数据(可接受)
     */
    public void flushComments() {
        if (commentBuffer.isEmpty()) return;
        List<Comment> batch = new java.util.ArrayList<>(500);
        commentBuffer.drainTo(batch, 500);  // 最多取500条
        if (!batch.isEmpty()) {
            // MyBatis Plus批量插入
            batch.forEach(commentMapper::insert);
            log.debug("[Comment] 批量写入弹幕 {} 条", batch.size());
        }
    }

    /**
     * 发送弹幕 - 核心方法
     * 1. 限流校验
     * 2. 内容过滤
     * 3. 放入缓冲队列 (异步写DB)
     * 4. 立即WebSocket广播 (不等DB)
     */
    public Comment sendComment(Long userId, String nickname, CommentRequest req) {
        // 1. 限流: 每用户每秒5条
        if (!rateLimiterService.checkCommentRateLimit(userId)) {
            throw new BusinessException(429, "发送太频繁, 请稍后再试");
        }

        // 2. 敏感词过滤 (简化: 实际用DFA算法)
        String filtered = filterContent(req.getContent());

        Comment comment = new Comment();
        comment.setRoomId(req.getRoomId());
        comment.setUserId(userId);
        comment.setContent(filtered);
        comment.setType("NORMAL");
        comment.setCreatedAt(LocalDateTime.now());

        // 3. 放入缓冲队列 (非阻塞, 满则丢弃 - 允许丢弹幕但不能阻塞主线程)
        boolean offered = commentBuffer.offer(comment);
        if (!offered) {
            log.warn("[Comment] 弹幕队列已满, 丢弃弹幕: roomId={}", req.getRoomId());
        }

        // 4. 立即广播 (不等DB写入)
        broadcastComment(comment, nickname);

        return comment;
    }

    /**
     * WebSocket广播弹幕到直播间
     * 面试: STOMP Topic vs Queue?
     * - /topic/room.xxx : 广播给所有订阅者 (弹幕)
     * - /user/queue/xxx : 点对点消息 (礼物通知)
     */
    private void broadcastComment(Comment comment, String nickname) {
        Map<String, Object> payload = Map.of(
                "userId", comment.getUserId(),
                "nickname", nickname,
                "content", comment.getContent(),
                "type", comment.getType(),
                "timestamp", comment.getCreatedAt().toString()
        );
        messagingTemplate.convertAndSend("/topic/room." + comment.getRoomId(), payload);
    }

    /**
     * 获取历史弹幕 (进房时拉取最近100条)
     */
    public List<Comment> getRecentComments(Long roomId) {
        return commentMapper.findLatestByRoomId(roomId, 100);
    }

    /**
     * 简单敏感词过滤 (实际生产用DFA算法或第三方API)
     */
    private String filterContent(String content) {
        // 简化实现
        return content.replaceAll("(?i)(spam|ad|广告)", "***");
    }

    public int getBufferSize() {
        return commentBuffer.size();
    }
}
