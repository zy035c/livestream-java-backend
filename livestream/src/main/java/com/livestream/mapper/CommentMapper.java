package com.livestream.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.livestream.model.entity.Comment;
import org.apache.ibatis.annotations.*;

import java.util.List;

@Mapper
public interface CommentMapper extends BaseMapper<Comment> {

    @Select("SELECT * FROM comment WHERE room_id = #{roomId} ORDER BY created_at DESC LIMIT #{limit}")
    List<Comment> findLatestByRoomId(@Param("roomId") Long roomId, @Param("limit") int limit);
}
