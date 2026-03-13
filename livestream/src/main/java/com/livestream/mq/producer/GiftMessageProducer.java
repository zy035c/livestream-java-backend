package com.livestream.mq.producer;

import com.livestream.config.RabbitConfig;
import com.livestream.mq.message.GiftMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * 礼物消息生产者
 *
 * 面试考点:
 * 1. 消息可靠性三部曲:
 *    a) 生产者 -> Broker: publisher-confirm + publisher-returns
 *    b) Broker持久化: 交换机durable=true + 队列durable=true + 消息persistent
 *    c) Broker -> 消费者: 手动ACK (消费成功后才确认)
 *
 * 2. CorrelationData: 关联生产者Confirm回调, 用于消息追踪
 *
 * 3. 消息幂等: 生产者和消费者都需要保证幂等
 *    - 生产者: 同一业务只发一次 (分布式锁保证)
 *    - 消费者: 同一消息可能被消费多次 (需幂等处理)
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GiftMessageProducer {

    private final RabbitTemplate rabbitTemplate;

    public void sendGiftMessage(GiftMessage message) {
        // CorrelationData用于Confirm回调关联
        CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());

        rabbitTemplate.convertAndSend(
                RabbitConfig.GIFT_EXCHANGE,
                RabbitConfig.GIFT_SEND_KEY,
                message,
                correlationData
        );

        log.debug("[MQ] 礼物消息已发送: sender={}, room={}, gift={}",
                message.getSenderId(), message.getRoomId(), message.getGiftName());
    }
}
