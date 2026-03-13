package com.livestream.model.entity;

import com.baomidou.mybatisplus.annotation.*;
import lombok.Data;
import java.time.LocalDateTime;

@Data
@TableName("streamer_revenue")
public class StreamerRevenue {
    @TableId(type = IdType.AUTO)
    private Long id;
    private Long streamerId;
    private Long totalCoins;
    @Version
    private Integer version;
    private LocalDateTime updatedAt;
}
