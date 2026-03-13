package com.livestream.controller;

import com.livestream.common.Result;
import com.livestream.model.dto.SendGiftRequest;
import com.livestream.model.entity.GiftRecord;
import com.livestream.security.JwtUtil;
import com.livestream.service.impl.GiftServiceImpl;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/gifts")
@RequiredArgsConstructor
public class GiftController {

    private final GiftServiceImpl giftService;
    private final JwtUtil jwtUtil;

    /**
     * 送礼接口 - 高并发核心接口
     * 演示: 分布式锁/乐观锁/幂等/限流/MQ/熔断器
     */
    @PostMapping("/send")
    public Result<GiftRecord> sendGift(
            @Valid @RequestBody SendGiftRequest req,
            @RequestHeader("Authorization") String auth) {
        Long userId = jwtUtil.extractUserId(auth.substring(7));
        GiftRecord record = giftService.sendGift(userId, req);
        return Result.ok(record);
    }
}
