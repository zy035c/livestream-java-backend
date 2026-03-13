package com.livestream.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.livestream.mapper.UserMapper;
import com.livestream.model.entity.User;
import com.livestream.model.vo.RankingVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.stereotype.Service;

import java.time.temporal.WeekFields;
import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * 排行榜服务 - Redis ZSet (Sorted Set)
 *
 * 面试考点:
 * 1. ZSet底层: 小数据用ziplist, 大数据用skiplist + dict
 *    skiplist(跳表): 多层索引链表, 平均O(logN)查找, 范围查询友好
 *    面试: 为什么用跳表而不是红黑树?
 *    答: 跳表范围查询ZRANGE O(logN+K), 红黑树需中序遍历; 实现简单; 并发好优化
 *
 * 2. 关键命令:
 *    ZADD key score member     : 添加(O(logN))
 *    ZINCRBY key delta member  : 原子增加(O(logN))
 *    ZREVRANGE key 0 N         : 降序取前N+1名(O(logN+K))
 *    ZREVRANK key member       : 获取降序排名(O(logN))
 *    ZSCORE key member         : 获取分数(O(1))
 *
 * 3. N+1查询问题修复: 批量IN查询用户信息, 而非循环单条查询
 *
 * 4. Pipeline vs 事务:
 *    Pipeline: 批量发命令减少RTT, 非原子, 中途可能失败
 *    MULTI/EXEC事务: 原子执行, 但不支持读取中间结果做条件判断
 *    面试: Lua脚本 = Pipeline + 原子性
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RankingServiceImpl {

    private final RedisTemplate<String, Object> redisTemplate;
    private final UserMapper userMapper;

    public static final String TOTAL_RANKING = "ranking:streamer:total";
    private static final String WEEKLY_RANKING_PREFIX = "ranking:weekly:";

    /**
     * 获取总榜 TOP N
     * 修复N+1: 批量查用户信息
     */
    public List<RankingVO> getTopStreamers(int topN) {
        Set<ZSetOperations.TypedTuple<Object>> tuples =
                redisTemplate.opsForZSet().reverseRangeWithScores(TOTAL_RANKING, 0, topN - 1);

        if (tuples == null || tuples.isEmpty()) return Collections.emptyList();

        // 1. 收集所有streamerId
        List<Long> streamerIds = tuples.stream()
                .map(t -> Long.parseLong(String.valueOf(t.getValue())))
                .toList();

        // 2. 批量查用户 (一次IN查询, 解决N+1问题)
        List<User> users = userMapper.selectList(
                new LambdaQueryWrapper<User>().in(User::getId, streamerIds));
        Map<Long, User> userMap = users.stream()
                .collect(Collectors.toMap(User::getId, Function.identity()));

        // 3. 组装结果
        List<RankingVO> result = new ArrayList<>();
        int rank = 1;
        for (ZSetOperations.TypedTuple<Object> tuple : tuples) {
            Long streamerId = Long.parseLong(String.valueOf(tuple.getValue()));
            User user = userMap.get(streamerId);

            RankingVO vo = new RankingVO();
            vo.setRank(rank);
            vo.setStreamerId(streamerId);
            vo.setStreamerName(user != null ? user.getNickname() : "未知主播");
            vo.setTotalGiftCoins(tuple.getScore() == null ? 0L : tuple.getScore().longValue());
            vo.setBadge(getBadge(rank));
            result.add(vo);
            rank++;
        }
        return result;
    }

    /**
     * 获取主播排名
     */
    public Map<String, Object> getStreamerRank(Long streamerId) {
        Long rank = redisTemplate.opsForZSet().reverseRank(TOTAL_RANKING, streamerId.toString());
        Double score = redisTemplate.opsForZSet().score(TOTAL_RANKING, streamerId.toString());
        return Map.of(
                "streamerId", streamerId,
                "rank", rank == null ? -1L : rank + 1,
                "totalCoins", score == null ? 0.0 : score
        );
    }

    /**
     * Pipeline批量更新排名
     * 面试: Pipeline原理?
     * 普通命令: 客户端→服务端→处理→返回, 每条1个RTT
     * Pipeline: 打包多条命令一次发送, 服务端批量处理, 只需1个RTT
     * 注意: Pipeline中的命令不能依赖前一条命令的结果
     */
    public void batchUpdateRankings(Map<Long, Long> streamerCoins) {
        if (streamerCoins.isEmpty()) return;
        redisTemplate.executePipelined(
                (org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                    streamerCoins.forEach((streamerId, coins) ->
                            conn.zSetCommands().zIncrBy(
                                    TOTAL_RANKING.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                                    coins.doubleValue(),
                                    streamerId.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8)
                            )
                    );
                    return null;
                });
        log.debug("[Ranking] Pipeline批量更新{}位主播排名", streamerCoins.size());
    }

    /**
     * 更新周榜
     */
    public void updateWeeklyRanking(Long streamerId, long coins) {
        String weekKey = getWeekKey();
        redisTemplate.opsForZSet().incrementScore(weekKey, streamerId.toString(), coins);
        redisTemplate.expire(weekKey, java.time.Duration.ofDays(8));
    }

    /**
     * 更新总榜 (由GiftService调用)
     */
    public void addScore(Long streamerId, long coins) {
        redisTemplate.opsForZSet().incrementScore(
                TOTAL_RANKING, streamerId.toString(), (double) coins);
        updateWeeklyRanking(streamerId, coins);
    }

    private String getWeekKey() {
        java.time.LocalDate now = java.time.LocalDate.now();
        int week = now.get(WeekFields.ISO.weekOfYear());
        return WEEKLY_RANKING_PREFIX + now.getYear() + "W" + String.format("%02d", week);
    }

    private String getBadge(int rank) {
        return switch (rank) {
            case 1 -> "🥇";
            case 2 -> "🥈";
            case 3 -> "🥉";
            default -> rank <= 10 ? "TOP10" : "";
        };
    }
}
