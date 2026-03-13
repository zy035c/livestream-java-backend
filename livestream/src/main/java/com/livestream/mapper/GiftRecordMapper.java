package com.livestream.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.livestream.model.entity.GiftRecord;
import org.apache.ibatis.annotations.*;

@Mapper
public interface GiftRecordMapper extends BaseMapper<GiftRecord> {

    @Select("SELECT COUNT(*) FROM gift_record WHERE idempotent_key = #{key}")
    int countByIdempotentKey(String key);
}
