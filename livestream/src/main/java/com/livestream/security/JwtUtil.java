package com.livestream.security;

import io.jsonwebtoken.*;
import io.jsonwebtoken.security.Keys;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.util.Date;

/**
 * JWT工具类
 *
 * 面试考点:
 * 1. JWT结构: Header.Payload.Signature (各自Base64Url编码)
 *    Payload不加密(只签名), 不要存敏感信息
 * 2. JWT无状态 vs Session有状态:
 *    - Session: 服务端存储, 天然支持失效, 不适合水平扩展
 *    - JWT: 客户端存储, 无状态水平扩展方便, 但主动失效复杂
 * 3. JWT登出方案:
 *    - 方案A: 短期access_token(5min) + 长期refresh_token, 登出仅失效refresh
 *    - 方案B: Redis黑名单 (本项目, 简单但需要额外Redis操作)
 * 4. HS256 vs RS256:
 *    - HS256: 对称密钥, 适合单体/简单场景
 *    - RS256: 非对称, 私钥签名公钥验证, 适合微服务(资源服务只需公钥)
 * 5. Token刷新: access_token过期后用refresh_token换新access_token
 */
@Slf4j
@Component
public class JwtUtil {

    @Value("${jwt.secret}")
    private String secret;

    @Value("${jwt.expiration:86400000}")
    private long expiration;

    @Value("${jwt.refresh-expiration:604800000}")
    private long refreshExpiration;

    private SecretKey getKey() {
        // 确保密钥长度足够 (HS256要求至少256bit = 32字节)
        byte[] keyBytes = secret.getBytes(StandardCharsets.UTF_8);
        if (keyBytes.length < 32) {
            // 补齐到32字节
            byte[] padded = new byte[32];
            System.arraycopy(keyBytes, 0, padded, 0, keyBytes.length);
            keyBytes = padded;
        }
        return Keys.hmacShaKeyFor(keyBytes);
    }

    public String generateToken(Long userId, String username, String role) {
        return buildToken(userId, username, role, expiration);
    }

    public String generateRefreshToken(Long userId, String username) {
        return buildToken(userId, username, null, refreshExpiration);
    }

    private String buildToken(Long userId, String username, String role, long ttl) {
        JwtBuilder builder = Jwts.builder()
                .subject(username)
                .claim("userId", userId)
                .issuedAt(new Date())
                .expiration(new Date(System.currentTimeMillis() + ttl))
                .signWith(getKey());
        if (role != null) builder.claim("role", role);
        return builder.compact();
    }

    public Claims parseToken(String token) {
        return Jwts.parser()
                .verifyWith(getKey())
                .build()
                .parseSignedClaims(token)
                .getPayload();
    }

    public boolean isTokenValid(String token) {
        try {
            Claims claims = parseToken(token);
            return !claims.getExpiration().before(new Date());
        } catch (ExpiredJwtException e) {
            log.debug("[JWT] Token已过期");
            return false;
        } catch (JwtException | IllegalArgumentException e) {
            log.debug("[JWT] Token无效: {}", e.getMessage());
            return false;
        }
    }

    public String extractUsername(String token) {
        return parseToken(token).getSubject();
    }

    public Long extractUserId(String token) {
        return parseToken(token).get("userId", Long.class);
    }

    /** 获取Token剩余有效期(毫秒), 用于设置黑名单TTL */
    public long getRemainingTtlMs(String token) {
        try {
            Date expiry = parseToken(token).getExpiration();
            long remaining = expiry.getTime() - System.currentTimeMillis();
            return Math.max(0, remaining);
        } catch (Exception e) {
            return 0;
        }
    }
}
