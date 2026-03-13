package com.livestream.controller;

import com.livestream.common.Result;
import com.livestream.model.vo.RankingVO;
import com.livestream.security.JwtUtil;
import com.livestream.service.impl.RankingServiceImpl;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/ranking")
@RequiredArgsConstructor
public class RankingController {

    private final RankingServiceImpl rankingService;
    private final JwtUtil jwtUtil;

    @GetMapping("/top")
    public Result<List<RankingVO>> top(@RequestParam(defaultValue = "50") int n) {
        return Result.ok(rankingService.getTopStreamers(Math.min(n, 100)));
    }

    @GetMapping("/streamer/{streamerId}")
    public Result<Map<String, Object>> streamerRank(@PathVariable Long streamerId) {
        return Result.ok(rankingService.getStreamerRank(streamerId));
    }
}
