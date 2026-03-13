package com.livestream.model.entity;

import com.baomidou.mybatisplus.annotation.*;
import lombok.Data;

import java.time.LocalDateTime;

@Data
@TableName("gift_record")
public class GiftRecord {
    @TableId(type = IdType.AUTO)
    private Long id;
    private Long roomId;
    private Long senderId;
    private Long streamerId;
    private Long giftId;
    private Integer giftCount;
    private Long coinAmount;
    private String idempotentKey;  // 幂等键
    private String status;
    private LocalDateTime createdAt;
}
