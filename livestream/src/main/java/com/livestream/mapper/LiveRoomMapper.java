package com.livestream.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.livestream.model.entity.LiveRoom;
import com.livestream.model.vo.LiveRoomVO;
import org.apache.ibatis.annotations.*;

import java.util.List;

@Mapper
public interface LiveRoomMapper extends BaseMapper<LiveRoom> {

    /**
     * 查询直播中的房间列表 (JOIN用户表)
     * 面试: 覆盖索引, idx_status_category 覆盖了status+category条件
     */
    @Select("""
        SELECT r.id, r.title, r.category, r.status, r.viewer_count,
               r.cover_url, r.started_at,
               u.nickname as streamer_name, u.avatar as streamer_avatar
        FROM live_room r
        JOIN user u ON r.streamer_id = u.id
        WHERE r.status = 'LIVE'
        ORDER BY r.viewer_count DESC
        LIMIT #{limit} OFFSET #{offset}
    """)
    List<LiveRoomVO> findLiveRooms(@Param("limit") int limit, @Param("offset") long offset);

    @Update("UPDATE live_room SET viewer_count = viewer_count + 1 WHERE id = #{roomId}")
    int incrementViewer(Long roomId);

    @Update("UPDATE live_room SET viewer_count = GREATEST(viewer_count - 1, 0) WHERE id = #{roomId}")
    int decrementViewer(Long roomId);
}
