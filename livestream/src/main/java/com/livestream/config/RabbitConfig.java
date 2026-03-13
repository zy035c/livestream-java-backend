package com.livestream.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Map;

/**
 * RabbitMQ 配置
 *
 * 面试考点:
 * 1. 死信队列(DLQ): 消息过期/队列满/消费拒绝 -> 转入死信队列
 * 2. 延迟消息: 使用 x-message-ttl + 死信路由 模拟延迟(无需插件)
 * 3. 消息确认: 生产者Confirm + 消费者手动ACK
 * 4. 消息幂等: 业务层idempotent_key去重 (不依赖MQ本身)
 * 5. Exchange类型: Direct/Topic/Fanout/Headers
 *
 * 架构:
 * Producer -> gift.exchange(Topic) -> gift.queue
 *                                      ↓ (nack/expire/overflow)
 *                              gift.dlq.exchange -> gift.dlq
 *                                      ↓
 *                              DeadLetterConsumer (告警/补偿)
 *
 * Producer -> delay.exchange -> delay.queue (TTL=10s) -> 无消费者
 *                                      ↓ (消息过期)
 *                              notification.exchange -> notification.queue
 */
@Slf4j
@Configuration
public class RabbitConfig {

    // ============================================================
    // Exchange 名称
    // ============================================================
    public static final String GIFT_EXCHANGE      = "gift.exchange";
    public static final String GIFT_DLQ_EXCHANGE  = "gift.dlq.exchange";
    public static final String NOTIFY_EXCHANGE     = "notification.exchange";
    public static final String DELAY_EXCHANGE      = "delay.exchange";

    // ============================================================
    // Queue 名称
    // ============================================================
    public static final String GIFT_QUEUE         = "gift.queue";
    public static final String GIFT_DLQ           = "gift.dead.letter.queue";
    public static final String NOTIFY_QUEUE       = "notification.queue";
    public static final String DELAY_QUEUE        = "delay.queue";  // 无消费者

    // ============================================================
    // Routing Key
    // ============================================================
    public static final String GIFT_ROUTING_KEY   = "gift.#";
    public static final String GIFT_SEND_KEY      = "gift.send";
    public static final String NOTIFY_ROUTING_KEY = "notify.#";
    public static final String DELAY_ROUTING_KEY  = "delay.stream.end";

    // ============================================================
    // Exchanges
    // ============================================================
    @Bean
    public TopicExchange giftExchange() {
        return ExchangeBuilder.topicExchange(GIFT_EXCHANGE).durable(true).build();
    }

    @Bean
    public DirectExchange giftDlqExchange() {
        // 死信专用交换机
        return ExchangeBuilder.directExchange(GIFT_DLQ_EXCHANGE).durable(true).build();
    }

    @Bean
    public TopicExchange notificationExchange() {
        return ExchangeBuilder.topicExchange(NOTIFY_EXCHANGE).durable(true).build();
    }

    /** 延迟用的"虚拟"交换机, 实际消息放入delay.queue等待TTL到期后转入notify */
    @Bean
    public DirectExchange delayExchange() {
        return ExchangeBuilder.directExchange(DELAY_EXCHANGE).durable(true).build();
    }

    // ============================================================
    // Queues (带死信配置)
    // ============================================================
    @Bean
    public Queue giftQueue() {
        Map<String, Object> args = new HashMap<>();
        // 面试: 这三个参数就是死信队列配置的核心
        args.put("x-dead-letter-exchange", GIFT_DLQ_EXCHANGE);  // 死信转发到哪个exchange
        args.put("x-dead-letter-routing-key", "gift.dlq");       // 死信routing key
        args.put("x-message-ttl", 30000);                        // 30秒未消费 -> 死信
        args.put("x-max-length", 100000);                        // 队列最大消息数
        return QueueBuilder.durable(GIFT_QUEUE).withArguments(args).build();
    }

    @Bean
    public Queue giftDeadLetterQueue() {
        // 死信队列本身不需要特殊配置
        return QueueBuilder.durable(GIFT_DLQ).build();
    }

    @Bean
    public Queue notificationQueue() {
        return QueueBuilder.durable(NOTIFY_QUEUE).build();
    }

    /**
     * 延迟队列: 无消费者, 消息TTL到期后作为死信转入notification.queue
     * 面试: 这是利用DLQ实现延迟消息的常见方案 (不需要rabbitmq_delayed_message_exchange插件)
     */
    @Bean
    public Queue delayQueue() {
        Map<String, Object> args = new HashMap<>();
        args.put("x-dead-letter-exchange", NOTIFY_EXCHANGE);    // 过期后转通知exchange
        args.put("x-dead-letter-routing-key", "notify.stream.end");
        // 注意: TTL在发消息时per-message设置, 而非队列级别, 以支持不同延迟时间
        return QueueBuilder.durable(DELAY_QUEUE).withArguments(args).build();
    }

    // ============================================================
    // Bindings
    // ============================================================
    @Bean
    public Binding giftBinding() {
        return BindingBuilder.bind(giftQueue()).to(giftExchange()).with(GIFT_ROUTING_KEY);
    }

    @Bean
    public Binding giftDlqBinding() {
        return BindingBuilder.bind(giftDeadLetterQueue()).to(giftDlqExchange()).with("gift.dlq");
    }

    @Bean
    public Binding notificationBinding() {
        return BindingBuilder.bind(notificationQueue()).to(notificationExchange()).with(NOTIFY_ROUTING_KEY);
    }

    @Bean
    public Binding delayBinding() {
        return BindingBuilder.bind(delayQueue()).to(delayExchange()).with(DELAY_ROUTING_KEY);
    }

    // ============================================================
    // RabbitTemplate - JSON消息序列化 + 生产者确认
    // ============================================================
    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(new Jackson2JsonMessageConverter());

        // 生产者Confirm回调 (面试考点: 如何保证消息不丢失?)
        template.setConfirmCallback((correlationData, ack, cause) -> {
            if (!ack) {
                log.error("[RabbitMQ] 消息发送失败, correlationId={}, cause={}",
                        correlationData != null ? correlationData.getId() : "unknown", cause);
                // 实际生产: 记录到DB, 定时重试
            }
        });

        // 路由失败回调 (消息找不到队列时触发)
        template.setReturnsCallback(returned -> {
            log.error("[RabbitMQ] 消息路由失败: exchange={}, routingKey={}, replyText={}",
                    returned.getExchange(), returned.getRoutingKey(), returned.getReplyText());
        });
        template.setMandatory(true);

        return template;
    }

    @Bean
    public Jackson2JsonMessageConverter messageConverter() {
        return new Jackson2JsonMessageConverter();
    }
}
