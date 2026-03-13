package com.livestream.mq.consumer;

import com.rabbitmq.client.Channel;
import com.livestream.config.RabbitConfig;
import com.livestream.mq.message.GiftMessage;
import com.livestream.service.impl.VideoStreamServiceImpl;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Duration;
import java.util.Map;

/**
 * 礼物消息消费者
 *
 * 面试考点:
 * 1. 手动ACK三种确认方式:
 *    - basicAck(tag, multiple): 确认消息
 *    - basicNack(tag, multiple, requeue): 拒绝, requeue=false -> 进死信队列
 *    - basicReject(tag, requeue): 拒绝单条
 *
 * 2. 幂等消费: 同一消息可能因网络问题被重复投递
 *    解决: Redis记录已处理的消息ID (messageId)
 *
 * 3. 消息重试: Spring AMQP配置retry, 超过最大次数进死信队列
 *
 * 4. 消费者并发: @RabbitListener concurrency属性
 *    - concurrency="5-10": 最少5个, 最多10个消费者线程
 *
 * 5. prefetch=10: 每次预取10条, 避免消费者OOM
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GiftMessageConsumer {

    private final SimpMessagingTemplate messagingTemplate;
    private final VideoStreamServiceImpl videoStreamService;
    private final RedisTemplate<String, Object> redisTemplate;

    /**
     * 消费礼物消息
     * concurrency: 5-10个并发消费者, 根据队列积压自动扩缩
     */
    @RabbitListener(
            queues = RabbitConfig.GIFT_QUEUE,
            concurrency = "5-10",
            ackMode = "MANUAL"
    )
    public void consumeGiftMessage(GiftMessage message,
                                    org.springframework.amqp.core.Message rawMessage,
                                    Channel channel) throws IOException {
        long deliveryTag = rawMessage.getMessageProperties().getDeliveryTag();
        String messageId = "consumed:gift:" + message.getSenderId() + ":" +
                message.getRoomId() + ":" + message.getSentAt();
        try {
            // ============================================================
            // 幂等检查: 防止重复消费
            // ============================================================
            if (Boolean.TRUE.equals(redisTemplate.hasKey(messageId))) {
                log.warn("[MQ:Gift] 重复消息, 忽略: messageId={}", messageId);
                channel.basicAck(deliveryTag, false);
                return;
            }

            // ============================================================
            // 业务处理: WebSocket广播礼物动效
            // ============================================================
            Map<String, Object> giftEvent = Map.of(
                    "type", "GIFT",
                    "senderId", message.getSenderId(),
                    "giftName", message.getGiftName(),
                    "giftIcon", message.getGiftIcon(),
                    "count", message.getCount(),
                    "coinAmount", message.getCoinAmount()
            );

            // 广播给直播间所有WebSocket观众
            messagingTemplate.convertAndSend("/topic/room." + message.getRoomId(), giftEvent);

            // 广播礼物特效给SSE连接的观众
            videoStreamService.broadcastEvent(message.getRoomId(), "gift", giftEvent);

            // ============================================================
            // 标记已消费 (幂等key保留1小时)
            // ============================================================
            redisTemplate.opsForValue().set(messageId, "1", Duration.ofHours(1));

            // ============================================================
            // 手动ACK: 消费成功
            // ============================================================
            channel.basicAck(deliveryTag, false);
            log.debug("[MQ:Gift] 消费成功: sender={}, room={}", message.getSenderId(), message.getRoomId());

        } catch (Exception e) {
            log.error("[MQ:Gift] 消费失败: {}", e.getMessage(), e);
            // requeue=false: 消费失败不重新入队 -> 转入死信队列
            // 面试: 什么时候requeue=true? 临时性故障(网络超时)可以重试
            channel.basicNack(deliveryTag, false, false);
        }
    }
}
