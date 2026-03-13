package com.livestream.model.entity;

import com.baomidou.mybatisplus.annotation.*;
import jakarta.persistence.*;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@NoArgsConstructor
@com.baomidou.mybatisplus.annotation.TableName("user")
public class User {

    @TableId(type = IdType.AUTO)
    private Long id;
    private String username;
    private String password;
    private String nickname;
    private String avatar;
    private String email;
    private Integer status;       // 1=正常 0=封禁
    private String role;          // USER/STREAMER/ADMIN
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}
