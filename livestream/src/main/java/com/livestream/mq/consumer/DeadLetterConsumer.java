package com.livestream.mq.consumer;

import com.rabbitmq.client.Channel;
import com.livestream.config.RabbitConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Map;

/**
 * 死信队列消费者
 *
 * 面试考点:
 * 1. 死信队列(DLQ, Dead Letter Queue)作用:
 *    - 消息进入DLQ的三种情况:
 *      a) 消费者basicNack/basicReject, requeue=false
 *      b) 消息超过队列TTL未被消费
 *      c) 队列满了, 无法再入队
 *
 * 2. 死信队列的意义:
 *    - 不让消息丢失 (持久化到DLQ)
 *    - 人工干预/补偿 (查看DLQ进行修复)
 *    - 告警通知 (本消费者发告警)
 *
 * 3. 延迟消息消费 (来自delay.queue的TTL过期消息):
 *    - 消息在delay.queue等待TTL后 -> 死信 -> notification.exchange -> notification.queue
 *    - 本消费者监听notification.queue处理延迟任务
 */
@Slf4j
@Component
public class DeadLetterConsumer {

    /**
     * 死信队列消费 - 礼物消息处理失败后的兜底
     */
    @RabbitListener(queues = RabbitConfig.GIFT_DLQ, ackMode = "MANUAL")
    public void consumeDeadLetter(Message message, Channel channel) throws IOException {
        long tag = message.getMessageProperties().getDeliveryTag();
        try {
            String body = new String(message.getBody());
            Map<String, Object> headers = message.getMessageProperties().getHeaders();

            log.error("[DLQ] 死信消息: headers={}, body={}",
                    headers, body.length() > 200 ? body.substring(0, 200) + "..." : body);

            // 实际生产: 记录到告警系统/人工处理队列, 发邮件/钉钉告警
            // alertService.sendAlert("礼物消息处理失败", body);
            // 补偿: 查询DB, 若送礼扣款成功但通知未发, 重新发通知

            channel.basicAck(tag, false);
        } catch (Exception e) {
            log.error("[DLQ] 死信处理失败", e);
            channel.basicAck(tag, false);  // 死信处理失败也ACK, 防止死信无限循环
        }
    }

    /**
     * 延迟通知消费 (来自delay.queue TTL过期转发)
     * 面试: 这就是用DLQ实现延迟消息的完整链路
     */
    @RabbitListener(queues = RabbitConfig.NOTIFY_QUEUE, ackMode = "MANUAL")
    public void consumeDelayedNotification(Message message, Channel channel) throws IOException {
        long tag = message.getMessageProperties().getDeliveryTag();
        try {
            String body = new String(message.getBody());
            log.info("[Notify] 处理延迟通知: {}", body);
            // 实际处理: 推送直播提醒、下播通知等
            channel.basicAck(tag, false);
        } catch (Exception e) {
            log.error("[Notify] 延迟通知处理失败", e);
            channel.basicNack(tag, false, false);
        }
    }
}
