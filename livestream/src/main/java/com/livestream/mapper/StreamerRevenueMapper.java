package com.livestream.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.livestream.model.entity.StreamerRevenue;
import org.apache.ibatis.annotations.*;

@Mapper
public interface StreamerRevenueMapper extends BaseMapper<StreamerRevenue> {

    @Select("SELECT * FROM streamer_revenue WHERE streamer_id = #{streamerId}")
    StreamerRevenue findByStreamerId(Long streamerId);
}
