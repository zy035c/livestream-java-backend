package com.livestream.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.livestream.model.entity.UserCoin;
import org.apache.ibatis.annotations.*;

@Mapper
public interface UserCoinMapper extends BaseMapper<UserCoin> {

    @Select("SELECT * FROM user_coin WHERE user_id = #{userId} FOR UPDATE")
    UserCoin selectForUpdate(Long userId);

    @Select("SELECT * FROM user_coin WHERE user_id = #{userId}")
    UserCoin findByUserId(Long userId);

    /**
     * 扣减金币 - 悲观锁版本 (配合 FOR UPDATE 使用)
     * 面试: 与乐观锁的区别? 适用场景?
     */
    @Update("UPDATE user_coin SET coins = coins - #{amount} WHERE user_id = #{userId} AND coins >= #{amount}")
    int deductCoins(@Param("userId") Long userId, @Param("amount") long amount);
}
