package com.livestream.controller;

import com.livestream.common.Result;
import com.livestream.mapper.UserMapper;
import com.livestream.model.dto.CommentRequest;
import com.livestream.model.entity.Comment;
import com.livestream.security.JwtUtil;
import com.livestream.service.impl.CommentServiceImpl;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.*;

import java.security.Principal;
import java.util.List;

@Controller
@RequiredArgsConstructor
public class CommentController {

    private final CommentServiceImpl commentService;
    private final JwtUtil jwtUtil;
    private final UserMapper userMapper;

    /** HTTP接口发弹幕 */
    @PostMapping("/comments/send")
    @ResponseBody
    public Result<Comment> send(@Valid @RequestBody CommentRequest req,
                                 @RequestHeader("Authorization") String auth) {
        Long userId = jwtUtil.extractUserId(auth.substring(7));
        String nickname = userMapper.selectById(userId).getNickname();
        return Result.ok(commentService.sendComment(userId, nickname, req));
    }

    /** 获取历史弹幕 */
    @GetMapping("/comments/room/{roomId}")
    @ResponseBody
    public Result<List<Comment>> history(@PathVariable Long roomId) {
        return Result.ok(commentService.getRecentComments(roomId));
    }

    /**
     * WebSocket STOMP接口发弹幕
     * 客户端发送到: /app/room.comment
     * 结果广播到: /topic/room.{roomId}  (由commentService.broadcastComment完成)
     *
     * 面试: STOMP的@MessageMapping和HTTP的@RequestMapping区别?
     * - @MessageMapping: 处理STOMP消息, 通过SimpMessagingTemplate广播
     * - 认证: Principal来自WebSocket握手时设置的SecurityContext
     */
    @MessageMapping("/room.comment")
    public void sendViaWebSocket(@Payload CommentRequest req, Principal principal) {
        if (principal == null) return;
        try {
            // principal.getName() = username, 由Spring Security WebSocket集成填充
            var user = userMapper.findByUsername(principal.getName());
            if (user != null) {
                commentService.sendComment(user.getId(), user.getNickname(), req);
            }
        } catch (Exception e) {
            // WebSocket消息处理失败静默忽略, 不影响其他连接
        }
    }

    @GetMapping("/comments/buffer-stats")
    @ResponseBody
    public Result<Integer> bufferStats() {
        return Result.ok(commentService.getBufferSize());
    }
}
