package com.livestream.model.entity;

import com.baomidou.mybatisplus.annotation.*;
import lombok.Data;

import java.time.LocalDateTime;

@Data
@TableName("live_room")
public class LiveRoom {

    @TableId(type = IdType.AUTO)
    private Long id;
    private Long streamerId;
    private String title;
    private String category;
    private String status;        // OFFLINE / LIVE / BANNED
    private String streamKey;
    private Integer viewerCount;
    private Integer maxViewers;
    private String coverUrl;
    private String description;
    private LocalDateTime startedAt;
    private LocalDateTime endedAt;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}
