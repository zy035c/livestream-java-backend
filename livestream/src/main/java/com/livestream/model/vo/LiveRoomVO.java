package com.livestream.model.vo;

import lombok.Data;

import java.time.LocalDateTime;

@Data
public class LiveRoomVO {
    private Long id;
    private String title;
    private String category;
    private String status;
    private Integer viewerCount;
    private String streamerName;
    private String streamerAvatar;
    private String coverUrl;
    private LocalDateTime startedAt;
}
