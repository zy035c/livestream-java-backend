package com.livestream.service.impl;

import com.livestream.cache.BloomFilterService;
import com.livestream.common.exception.BusinessException;
import com.livestream.mapper.UserCoinMapper;
import com.livestream.mapper.UserMapper;
import com.livestream.model.dto.LoginRequest;
import com.livestream.model.dto.RegisterRequest;
import com.livestream.model.entity.User;
import com.livestream.model.entity.UserCoin;
import com.livestream.security.JwtUtil;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 用户服务
 *
 * 面试考点:
 * 1. 注册TOCTOU问题: check-then-act 在并发下不安全
 *    解法: DB唯一约束 + 捕获DuplicateKeyException (比加锁更简单)
 * 2. @Transactional传播: 默认REQUIRED (外层事务存在则加入)
 *    用户+金币表同一事务, 保证原子性
 * 3. 缓存穿透三板斧:
 *    a) BloomFilter: 一定不存在直接拒绝
 *    b) 缓存空值: 短TTL(30s)防止大量无效查询打穿DB
 *    c) 分布式互斥锁: 防缓存击穿(同一key只有一个请求去加载)
 * 4. JWT黑名单: 使用SHA256(token)作为key, 存剩余TTL避免无效数据积累
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class UserServiceImpl {

    private final UserMapper userMapper;
    private final UserCoinMapper userCoinMapper;
    private final PasswordEncoder passwordEncoder;
    private final JwtUtil jwtUtil;
    private final AuthenticationManager authenticationManager;
    private final BloomFilterService bloomFilterService;
    private final RedisTemplate<String, Object> redisTemplate;

    private static final String USER_CACHE_PREFIX = "cache:user:";
    private static final Duration USER_CACHE_TTL = Duration.ofMinutes(30);
    private static final String REGISTER_LOCK_PREFIX = "lock:register:";

    /**
     * 用户注册
     *
     * 并发安全: 不用先查再插的方式, 直接插入依赖DB唯一约束
     * 面试: 为什么不用synchronized? 多实例部署时JVM锁失效
     */
    @Transactional(rollbackFor = Exception.class)
    public Map<String, Object> register(RegisterRequest req) {
        User user = new User();
        user.setUsername(req.getUsername());
        user.setPassword(passwordEncoder.encode(req.getPassword()));
        user.setNickname(req.getNickname());
        user.setEmail(req.getEmail());
        user.setStatus(1);
        user.setRole("USER");

        try {
            userMapper.insert(user);
        } catch (DuplicateKeyException e) {
            // DB唯一约束兜底, 比先查后插更安全(避免TOCTOU)
            throw new BusinessException("用户名或邮箱已存在");
        }

        // 初始化金币账户 (同一事务: 两者同时成功或失败)
        UserCoin coin = new UserCoin();
        coin.setUserId(user.getId());
        coin.setCoins(1000L);
        coin.setVersion(0);
        userCoinMapper.insert(coin);

        // 写入BloomFilter
        bloomFilterService.addUser(user.getId());

        log.info("[User] 注册成功: username={}, userId={}", req.getUsername(), user.getId());
        return Map.of("userId", user.getId(), "message", "注册成功, 赠送1000金币");
    }

    /**
     * 登录
     */
    public Map<String, Object> login(LoginRequest req) {
        authenticationManager.authenticate(
                new UsernamePasswordAuthenticationToken(req.getUsername(), req.getPassword()));

        User user = userMapper.findByUsername(req.getUsername());
        String accessToken = jwtUtil.generateToken(user.getId(), user.getUsername(), user.getRole());
        String refreshToken = jwtUtil.generateRefreshToken(user.getId(), user.getUsername());

        cacheUser(user);

        return Map.of(
                "accessToken", accessToken,
                "refreshToken", refreshToken,
                "userId", user.getId(),
                "nickname", user.getNickname(),
                "role", user.getRole()
        );
    }

    /**
     * 获取用户信息 - 多级缓存防穿透
     *
     * 流程: BloomFilter → Redis缓存 → 分布式互斥锁 → DB → 写缓存
     * 面试: 缓存击穿 vs 缓存穿透 vs 缓存雪崩的区别?
     * - 穿透: 查询不存在的key, 每次都打DB
     * - 击穿: 热点key过期, 大量并发同时打DB
     * - 雪崩: 大量key同时过期, 流量冲击DB
     */
    public User getUserById(Long userId) {
        // 1. BloomFilter: 一定不存在 → 直接返回404
        if (!bloomFilterService.mightExistUser(userId)) {
            throw new BusinessException(404, "用户不存在");
        }

        String cacheKey = USER_CACHE_PREFIX + userId;

        // 2. 查Redis (L2缓存)
        Object cached = redisTemplate.opsForValue().get(cacheKey);
        if (cached instanceof User u) {
            return u;
        }
        if ("".equals(cached)) {
            // 缓存了空值(防穿透)
            throw new BusinessException(404, "用户不存在");
        }

        // 3. 缓存未命中, 加分布式互斥锁防击穿
        // 面试: 为什么这里要用锁? 防止N个请求同时发现缓存失效后都去查DB
        String lockKey = "lock:user:load:" + userId;
        Boolean locked = redisTemplate.opsForValue()
                .setIfAbsent(lockKey, "1", Duration.ofSeconds(5));

        if (Boolean.TRUE.equals(locked)) {
            try {
                // 双重检查(DCL): 拿到锁后再查一次缓存
                cached = redisTemplate.opsForValue().get(cacheKey);
                if (cached instanceof User u) return u;

                User user = userMapper.selectById(userId);
                if (user == null) {
                    // 缓存空值, 防止缓存穿透
                    redisTemplate.opsForValue().set(cacheKey, "", Duration.ofSeconds(30));
                    throw new BusinessException(404, "用户不存在");
                }
                cacheUser(user);
                return user;
            } finally {
                redisTemplate.delete(lockKey);
            }
        } else {
            // 没抢到锁, 短暂等待后重试 (简化: 直接查DB降级)
            User user = userMapper.selectById(userId);
            if (user == null) throw new BusinessException(404, "用户不存在");
            return user;
        }
    }

    /**
     * 登出: JWT加入黑名单
     * 面试: 为什么TTL = token剩余有效期?
     * 答: token本身到期后自然失效, 黑名单只需存到token过期时间即可
     *     固定存24h会浪费Redis内存(短期token也存了很久)
     */
    public void logout(String token) {
        long remainingMs = jwtUtil.getRemainingTtlMs(token);
        if (remainingMs <= 0) return;  // 已过期, 无需加黑名单

        String tokenHash = sha256Hex(token);
        String key = "jwt:blacklist:" + tokenHash;
        redisTemplate.opsForValue().set(key, "1",
                Duration.ofMillis(remainingMs + 1000));  // +1s buffer
    }

    private void cacheUser(User user) {
        String key = USER_CACHE_PREFIX + user.getId();
        // 面试: TTL随机抖动防缓存雪崩
        long ttlSeconds = USER_CACHE_TTL.getSeconds() + (long)(Math.random() * 300);
        redisTemplate.opsForValue().set(key, user, Duration.ofSeconds(ttlSeconds));
    }

    private String sha256Hex(String input) {
        try {
            var md = java.security.MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(input.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            var sb = new StringBuilder();
            for (byte b : hash) sb.append(String.format("%02x", b));
            return sb.toString();
        } catch (Exception e) {
            return String.valueOf(input.hashCode());
        }
    }
}
