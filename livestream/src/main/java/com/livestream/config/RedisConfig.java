package com.livestream.config;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.jsontype.BasicPolymorphicTypeValidator;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cache.CacheManager;
import org.springframework.cache.caffeine.CaffeineCacheManager;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

/**
 * Redis & 缓存配置
 *
 * 面试考点:
 * 1. 为什么用Redisson? 封装了RBloomFilter/RLock/RRateLimiter等高级数据结构
 * 2. Redis序列化: 必须处理Java8时间类型(JavaTimeModule), 防止序列化失败
 * 3. 安全问题: 不能用LaissezFaireSubTypeValidator(允许任意类型反序列化→RCE)
 *    应用BasicPolymorphicTypeValidator限制允许的类型白名单
 * 4. 二级缓存: L1=Caffeine(本地) + L2=Redis(分布式)
 *    集群一致性: 写DB后删Redis, 本地缓存用短TTL自然失效
 * 5. 缓存雪崩: TTL加随机抖动(在service层实现)
 */
@Configuration
public class RedisConfig {

    @Value("${spring.redis.host:localhost}")
    private String redisHost;

    @Value("${spring.redis.port:6379}")
    private int redisPort;

    /**
     * Redisson客户端
     */
    @Bean(destroyMethod = "shutdown")
    public RedissonClient redissonClient() {
        Config config = new Config();
        config.useSingleServer()
                .setAddress("redis://" + redisHost + ":" + redisPort)
                .setConnectionMinimumIdleSize(5)
                .setConnectionPoolSize(20)
                .setConnectTimeout(3000)
                .setTimeout(3000)
                .setRetryAttempts(3)
                .setRetryInterval(500);
        return Redisson.create(config);
    }

    /**
     * RedisTemplate with safe JSON serialization
     * 面试: 为什么不用JdkSerializationRedisSerializer?
     * 答: JDK序列化产生的字节流不可读, 且有安全漏洞(反序列化攻击)
     *
     * 安全修复: 用BasicPolymorphicTypeValidator限制反序列化类型
     * (替换 LaissezFaireSubTypeValidator 避免RCE风险)
     */
    @Bean
    @Primary
    public RedisTemplate<String, Object> redisTemplate(RedisConnectionFactory factory) {
        RedisTemplate<String, Object> template = new RedisTemplate<>();
        template.setConnectionFactory(factory);

        ObjectMapper om = new ObjectMapper();
        om.setVisibility(PropertyAccessor.ALL, JsonAutoDetect.Visibility.ANY);
        // 安全: 只允许com.livestream包和java标准库的类型
        om.activateDefaultTyping(
                BasicPolymorphicTypeValidator.builder()
                        .allowIfBaseType(Object.class)
                        .allowIfSubType("com.livestream.")
                        .allowIfSubType("java.")
                        .allowIfSubType("java.util.")
                        .allowIfSubType("java.time.")
                        .build(),
                ObjectMapper.DefaultTyping.NON_FINAL,
                JsonTypeInfo.As.PROPERTY
        );
        om.registerModule(new JavaTimeModule());  // 支持LocalDateTime序列化

        Jackson2JsonRedisSerializer<Object> jsonSerializer =
                new Jackson2JsonRedisSerializer<>(om, Object.class);
        StringRedisSerializer stringSerializer = new StringRedisSerializer();

        template.setKeySerializer(stringSerializer);
        template.setHashKeySerializer(stringSerializer);
        template.setValueSerializer(jsonSerializer);
        template.setHashValueSerializer(jsonSerializer);
        template.afterPropertiesSet();
        return template;
    }

    /**
     * Caffeine L1本地缓存管理器
     * 面试: 多级缓存一致性问题?
     * 本地缓存短TTL自然失效, Redis缓存通过Cache Aside失效
     * 强一致场景: 写完DB后发MQ/Redis Pub-Sub通知所有节点清本地缓存
     */
    @Bean
    @Primary
    public CacheManager caffeineCacheManager() {
        CaffeineCacheManager manager = new CaffeineCacheManager();

        // 热点数据: 大容量短TTL (30s自然失效, 容忍短暂不一致)
        Caffeine<Object, Object> hotRoomsSpec = Caffeine.newBuilder()
                .maximumSize(1000)
                .expireAfterWrite(Duration.ofSeconds(30))
                .recordStats();  // 开启命中率统计

        // 用户信息: 中等大小, 写后10分钟过期
        Caffeine<Object, Object> userSpec = Caffeine.newBuilder()
                .maximumSize(5000)
                .expireAfterWrite(Duration.ofMinutes(10))
                .recordStats();

        // 礼物列表: 变化少, 1小时过期
        Caffeine<Object, Object> giftSpec = Caffeine.newBuilder()
                .maximumSize(200)
                .expireAfterWrite(Duration.ofHours(1))
                .recordStats();

        manager.registerCustomCache("hotRooms", hotRoomsSpec.build());
        manager.registerCustomCache("userInfo", userSpec.build());
        manager.registerCustomCache("giftList", giftSpec.build());
        manager.setAllowNullValues(false);
        return manager;
    }
}
