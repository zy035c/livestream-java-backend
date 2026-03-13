package com.livestream.model.entity;

import com.baomidou.mybatisplus.annotation.*;
import lombok.Data;

import java.time.LocalDateTime;

@Data
@TableName("comment")
public class Comment {
    @TableId(type = IdType.AUTO)
    private Long id;
    private Long roomId;
    private Long userId;
    private String content;
    private String type;          // NORMAL / GIFT / SYSTEM
    private LocalDateTime createdAt;
}
