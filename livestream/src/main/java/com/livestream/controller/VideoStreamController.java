package com.livestream.controller;

import com.livestream.common.Result;
import com.livestream.security.JwtUtil;
import com.livestream.service.impl.VideoStreamServiceImpl;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.Map;

@RestController
@RequestMapping("/video")
@RequiredArgsConstructor
public class VideoStreamController {

    private final VideoStreamServiceImpl videoStreamService;
    private final JwtUtil jwtUtil;

    /**
     * SSE视频流订阅
     * MediaType.TEXT_EVENT_STREAM_VALUE: 告诉客户端这是SSE流
     *
     * 面试: 为什么不用普通HTTP传视频?
     * - 普通HTTP: 请求-响应模式, 不适合持续推送
     * - SSE: 一次连接, 持续推送, 自动重连
     * - 生产环境: 实际使用CDN + HLS/DASH协议
     */
    @GetMapping(value = "/stream/{roomId}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream(@PathVariable Long roomId,
                              @RequestParam(required = false) String token) {
        Long userId = 0L;
        if (token != null && jwtUtil.isTokenValid(token)) {
            userId = jwtUtil.extractUserId(token);
        }
        return videoStreamService.subscribeStream(roomId, userId);
    }

    @GetMapping("/stats")
    public Result<Map<String, Object>> stats() {
        return Result.ok(videoStreamService.getStats());
    }
}
