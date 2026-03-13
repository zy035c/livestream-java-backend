package com.livestream.model.entity;

import com.baomidou.mybatisplus.annotation.*;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 用户金币表 - 乐观锁演示
 *
 * 面试考点:
 * 1. @Version 乐观锁: 更新时自动携带version条件, CAS机制
 * 2. 乐观锁 vs 悲观锁适用场景:
 *    - 乐观锁: 读多写少, 冲突概率低
 *    - 悲观锁(SELECT FOR UPDATE): 写多, 冲突概率高
 * 3. 乐观锁更新失败(version不匹配)返回0行, 需要重试
 */
@Data
@TableName("user_coin")
public class UserCoin {

    @TableId(type = IdType.AUTO)
    private Long id;

    private Long userId;

    private Long coins;

    /** 乐观锁版本号 - MyBatis Plus自动处理 */
    @Version
    private Integer version;

    private LocalDateTime updatedAt;
}
