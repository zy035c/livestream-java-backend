package com.livestream.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.simp.config.MessageBrokerRegistry;
import org.springframework.web.socket.config.annotation.EnableWebSocketMessageBroker;
import org.springframework.web.socket.config.annotation.StompEndpointRegistry;
import org.springframework.web.socket.config.annotation.WebSocketMessageBrokerConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketTransportRegistration;

/**
 * WebSocket (STOMP) 配置 - 用于实时弹幕
 *
 * 面试考点:
 * 1. WebSocket vs SSE vs HTTP Long Polling 的区别?
 *    - WebSocket: 全双工, 适合双向通信(弹幕)
 *    - SSE: 服务端单向推送, 适合视频流/进度通知
 *    - Long Polling: 兼容性好但开销大
 * 2. STOMP协议: Simple Text Oriented Messaging Protocol
 *    - 基于WebSocket, 增加了订阅/发布语义
 * 3. 高并发WebSocket: 每个连接消耗约40KB内存, 10万并发需约4GB
 * 4. 心跳机制: 防止连接无效占用
 */
@Configuration
@EnableWebSocketMessageBroker
public class WebSocketConfig implements WebSocketMessageBrokerConfigurer {

    @Override
    public void configureMessageBroker(MessageBrokerRegistry config) {
        // 内存消息代理 (生产环境可替换为RabbitMQ STOMP broker relay实现集群)
        config.enableSimpleBroker("/topic", "/queue");
        // 客户端发送消息的前缀
        config.setApplicationDestinationPrefixes("/app");
        // 用户专属消息前缀 (点对点通知)
        config.setUserDestinationPrefix("/user");
    }

    @Override
    public void registerStompEndpoints(StompEndpointRegistry registry) {
        registry.addEndpoint("/ws/danmu")
                .setAllowedOriginPatterns("*")
                .withSockJS()  // 降级支持: 不支持WebSocket时自动切换到长轮询
                    .setHeartbeatTime(25000)
                    .setDisconnectDelay(5000);
    }

    @Override
    public void configureWebSocketTransport(WebSocketTransportRegistration registration) {
        // 限制消息大小, 防止大消息攻击
        registration.setMessageSizeLimit(64 * 1024);       // 64KB
        registration.setSendBufferSizeLimit(512 * 1024);   // 512KB
        registration.setSendTimeLimit(20 * 1000);          // 20秒超时
    }
}
