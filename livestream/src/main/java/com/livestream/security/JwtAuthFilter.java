package com.livestream.security;

import jakarta.servlet.*;
import jakarta.servlet.http.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * JWT认证过滤器
 *
 * 面试考点:
 * 1. OncePerRequestFilter: 保证每次请求只执行一次过滤(forward/include时不重复执行)
 * 2. JWT登出: JWT无状态本身不支持主动失效, 用Redis黑名单模拟
 *    - 黑名单key = SHA-256(token), 避免存原始token(安全+节省空间)
 *    - TTL = token剩余有效期 (不能用固定1天, 否则短期token也会在黑名单存24h)
 * 3. SecurityContextHolder: ThreadLocal存储, 每次请求结束自动清理
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class JwtAuthFilter extends OncePerRequestFilter {

    private final JwtUtil jwtUtil;
    private final UserDetailsService userDetailsService;
    private final RedisTemplate<String, Object> redisTemplate;

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {
        String token = extractToken(request);
        if (token != null && jwtUtil.isTokenValid(token)) {
            // 检查Redis黑名单 (实现JWT登出)
            // 使用SHA-256摘要作为key, 避免存原始token (防止token泄露)
            String tokenHash = sha256(token);
            String blacklistKey = "jwt:blacklist:" + tokenHash;
            if (Boolean.TRUE.equals(redisTemplate.hasKey(blacklistKey))) {
                log.debug("[JwtFilter] Token已在黑名单中");
                chain.doFilter(request, response);
                return;
            }

            String username = jwtUtil.extractUsername(token);
            UserDetails userDetails = userDetailsService.loadUserByUsername(username);

            UsernamePasswordAuthenticationToken auth =
                    new UsernamePasswordAuthenticationToken(
                            userDetails, null, userDetails.getAuthorities());
            SecurityContextHolder.getContext().setAuthentication(auth);
        }
        chain.doFilter(request, response);
    }

    private String extractToken(HttpServletRequest request) {
        String header = request.getHeader("Authorization");
        if (StringUtils.hasText(header) && header.startsWith("Bearer ")) {
            return header.substring(7);
        }
        return null;
    }

    private String sha256(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder();
            for (byte b : hash) sb.append(String.format("%02x", b));
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            // SHA-256始终可用
            return input.substring(Math.max(0, input.length() - 40));
        }
    }
}
