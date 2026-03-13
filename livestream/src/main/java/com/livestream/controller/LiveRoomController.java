package com.livestream.controller;

import com.livestream.common.Result;
import com.livestream.model.entity.LiveRoom;
import com.livestream.model.vo.LiveRoomVO;
import com.livestream.security.JwtUtil;
import com.livestream.service.impl.LiveRoomServiceImpl;
import lombok.RequiredArgsConstructor;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/rooms")
@RequiredArgsConstructor
public class LiveRoomController {

    private final LiveRoomServiceImpl roomService;
    private final JwtUtil jwtUtil;

    @GetMapping("/list")
    public Result<List<LiveRoomVO>> list(
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "20") int size) {
        return Result.ok(roomService.getLiveRooms(page, size));
    }

    @PostMapping("/{roomId}/start")
    @PreAuthorize("hasRole('STREAMER') or hasRole('ADMIN')")
    public Result<LiveRoom> start(@PathVariable Long roomId,
                                   @RequestParam String title,
                                   @RequestHeader("Authorization") String auth) {
        Long streamerId = jwtUtil.extractUserId(auth.substring(7));
        return Result.ok(roomService.startStream(streamerId, roomId, title));
    }

    @PostMapping("/{roomId}/stop")
    @PreAuthorize("hasRole('STREAMER') or hasRole('ADMIN')")
    public Result<Void> stop(@PathVariable Long roomId,
                              @RequestHeader("Authorization") String auth) {
        Long streamerId = jwtUtil.extractUserId(auth.substring(7));
        roomService.stopStream(streamerId, roomId);
        return Result.ok();
    }

    @PostMapping("/{roomId}/join")
    public Result<Map<String, Object>> join(@PathVariable Long roomId,
                                             @RequestHeader("Authorization") String auth) {
        Long userId = jwtUtil.extractUserId(auth.substring(7));
        boolean success = roomService.joinRoom(userId, roomId);
        if (!success) return Result.fail(403, "直播间已满或已下播");
        return Result.ok(Map.of("message", "进入成功", "roomId", roomId));
    }

    @PostMapping("/{roomId}/leave")
    public Result<Void> leave(@PathVariable Long roomId,
                               @RequestHeader("Authorization") String auth) {
        Long userId = jwtUtil.extractUserId(auth.substring(7));
        roomService.leaveRoom(userId, roomId);
        return Result.ok();
    }

    @GetMapping("/stats")
    public Result<Map<String, Object>> stats() {
        return Result.ok(Map.of("totalLive", roomService.getTotalLiveRooms()));
    }
}
