-- ============================================================
-- LiveStream Pro Database Schema
-- ============================================================

CREATE DATABASE IF NOT EXISTS livestream CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE livestream;

-- 用户表
CREATE TABLE IF NOT EXISTS `user` (
    `id`          BIGINT       NOT NULL AUTO_INCREMENT COMMENT '用户ID',
    `username`    VARCHAR(50)  NOT NULL COMMENT '用户名',
    `password`    VARCHAR(255) NOT NULL COMMENT '密码(BCrypt)',
    `nickname`    VARCHAR(100) NOT NULL COMMENT '昵称',
    `avatar`      VARCHAR(500) DEFAULT NULL COMMENT '头像URL',
    `email`       VARCHAR(255) DEFAULT NULL COMMENT '邮箱',
    `status`      TINYINT      NOT NULL DEFAULT 1 COMMENT '状态: 1=正常 0=封禁',
    `role`        VARCHAR(20)  NOT NULL DEFAULT 'USER' COMMENT '角色: USER/STREAMER/ADMIN',
    `created_at`  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `updated_at`  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_username` (`username`),
    UNIQUE KEY `uk_email` (`email`),
    KEY `idx_status` (`status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户表';

-- 用户金币表 (乐观锁演示)
CREATE TABLE IF NOT EXISTS `user_coin` (
    `id`         BIGINT NOT NULL AUTO_INCREMENT,
    `user_id`    BIGINT NOT NULL COMMENT '用户ID',
    `coins`      BIGINT NOT NULL DEFAULT 0 COMMENT '金币余额',
    `version`    INT    NOT NULL DEFAULT 0 COMMENT '乐观锁版本号',
    `updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_user_id` (`user_id`),
    CONSTRAINT `fk_coin_user` FOREIGN KEY (`user_id`) REFERENCES `user` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户金币表(乐观锁)';

-- 直播间表
CREATE TABLE IF NOT EXISTS `live_room` (
    `id`           BIGINT       NOT NULL AUTO_INCREMENT COMMENT '直播间ID',
    `streamer_id`  BIGINT       NOT NULL COMMENT '主播用户ID',
    `title`        VARCHAR(200) NOT NULL COMMENT '直播标题',
    `category`     VARCHAR(50)  NOT NULL DEFAULT 'GAME' COMMENT '分类: GAME/MUSIC/CHAT/SPORT',
    `status`       VARCHAR(20)  NOT NULL DEFAULT 'OFFLINE' COMMENT '状态: OFFLINE/LIVE/BANNED',
    `stream_key`   VARCHAR(100) UNIQUE COMMENT '推流密钥',
    `viewer_count` INT          NOT NULL DEFAULT 0 COMMENT '当前观看人数',
    `max_viewers`  INT          NOT NULL DEFAULT 10000 COMMENT '最大容量',
    `cover_url`    VARCHAR(500) DEFAULT NULL COMMENT '封面URL',
    `description`  TEXT         DEFAULT NULL COMMENT '简介',
    `started_at`   DATETIME     DEFAULT NULL COMMENT '开播时间',
    `ended_at`     DATETIME     DEFAULT NULL COMMENT '下播时间',
    `created_at`   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `updated_at`   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    KEY `idx_streamer` (`streamer_id`),
    KEY `idx_status_category` (`status`, `category`),  -- 复合索引: 按状态+分类筛选
    KEY `idx_viewer_count` (`viewer_count`),
    CONSTRAINT `fk_room_streamer` FOREIGN KEY (`streamer_id`) REFERENCES `user` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='直播间表';

-- 礼物类型表
CREATE TABLE IF NOT EXISTS `gift` (
    `id`         BIGINT       NOT NULL AUTO_INCREMENT,
    `name`       VARCHAR(50)  NOT NULL COMMENT '礼物名称',
    `icon`       VARCHAR(200) NOT NULL COMMENT '礼物图标',
    `coin_price` INT          NOT NULL COMMENT '金币价格',
    `effect`     VARCHAR(50)  DEFAULT NULL COMMENT '特效类型',
    `status`     TINYINT      NOT NULL DEFAULT 1,
    PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='礼物类型';

-- 送礼记录表 (业务核心: 高并发写入)
CREATE TABLE IF NOT EXISTS `gift_record` (
    `id`              BIGINT       NOT NULL AUTO_INCREMENT,
    `room_id`         BIGINT       NOT NULL COMMENT '直播间ID',
    `sender_id`       BIGINT       NOT NULL COMMENT '送礼用户ID',
    `streamer_id`     BIGINT       NOT NULL COMMENT '主播ID',
    `gift_id`         BIGINT       NOT NULL COMMENT '礼物ID',
    `gift_count`      INT          NOT NULL DEFAULT 1 COMMENT '数量',
    `coin_amount`     BIGINT       NOT NULL COMMENT '消耗金币',
    `idempotent_key`  VARCHAR(100) NOT NULL COMMENT '幂等键(防重复)',
    `status`          VARCHAR(20)  NOT NULL DEFAULT 'SUCCESS' COMMENT 'SUCCESS/FAILED/REFUNDED',
    `created_at`      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_idempotent` (`idempotent_key`),  -- 幂等性保证
    KEY `idx_room_created` (`room_id`, `created_at`),
    KEY `idx_sender` (`sender_id`),
    KEY `idx_streamer_created` (`streamer_id`, `created_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='送礼记录(幂等+高并发写)';

-- 弹幕评论表 (大数据量: 按room_id+日期分区)
CREATE TABLE IF NOT EXISTS `comment` (
    `id`         BIGINT       NOT NULL AUTO_INCREMENT,
    `room_id`    BIGINT       NOT NULL COMMENT '直播间ID',
    `user_id`    BIGINT       NOT NULL COMMENT '用户ID',
    `content`    VARCHAR(500) NOT NULL COMMENT '弹幕内容',
    `type`       VARCHAR(20)  NOT NULL DEFAULT 'NORMAL' COMMENT 'NORMAL/GIFT/SYSTEM',
    `created_at` DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '毫秒级时间戳',
    PRIMARY KEY (`id`),
    KEY `idx_room_created` (`room_id`, `created_at`),  -- 查询直播间最新弹幕
    KEY `idx_user` (`user_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='弹幕表'
PARTITION BY RANGE (TO_DAYS(created_at)) (
    PARTITION p_past VALUES LESS THAN (TO_DAYS('2026-01-01')),
    PARTITION p_2026_q1 VALUES LESS THAN (TO_DAYS('2026-04-01')),
    PARTITION p_2026_q2 VALUES LESS THAN (TO_DAYS('2026-07-01')),
    PARTITION p_2026_q3 VALUES LESS THAN (TO_DAYS('2026-10-01')),
    PARTITION p_future VALUES LESS THAN MAXVALUE
);

-- 主播收益表
CREATE TABLE IF NOT EXISTS `streamer_revenue` (
    `id`           BIGINT NOT NULL AUTO_INCREMENT,
    `streamer_id`  BIGINT NOT NULL COMMENT '主播ID',
    `total_coins`  BIGINT NOT NULL DEFAULT 0 COMMENT '总收益金币',
    `version`      INT    NOT NULL DEFAULT 0 COMMENT '乐观锁版本',
    `updated_at`   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_streamer` (`streamer_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='主播收益(乐观锁)';

-- ============================================================
-- 初始化测试数据
-- ============================================================
INSERT INTO `gift` (`name`, `icon`, `coin_price`, `effect`) VALUES
('小心心', '❤️', 1, 'FLOAT'),
('棒棒糖', '🍭', 10, 'SPIN'),
('火箭', '🚀', 500, 'ROCKET'),
('星星', '⭐', 50, 'STAR'),
('钻石', '💎', 1000, 'DIAMOND');

-- 创建测试账号 (密码均为 password123, BCrypt加密)
INSERT INTO `user` (`username`, `password`, `nickname`, `role`) VALUES
('admin', '$2a$10$N.zmdr9k7uOCQb376NoUnuTJ8iAt6Z5EHsM8lE9lBOsl7iAt6Z5EH', 'Admin', 'ADMIN'),
('streamer1', '$2a$10$N.zmdr9k7uOCQb376NoUnuTJ8iAt6Z5EHsM8lE9lBOsl7iAt6Z5EH', '天选主播', 'STREAMER'),
('streamer2', '$2a$10$N.zmdr9k7uOCQb376NoUnuTJ8iAt6Z5EHsM8lE9lBOsl7iAt6Z5EH', '游戏达人', 'STREAMER');

INSERT INTO `user_coin` (`user_id`, `coins`) SELECT id, 10000 FROM `user`;

INSERT INTO `live_room` (`streamer_id`, `title`, `category`, `stream_key`) VALUES
(2, '天选主播的第一场直播', 'CHAT', 'key-streamer1-001'),
(3, '王者荣耀高分局', 'GAME', 'key-streamer2-001');

INSERT INTO `streamer_revenue` (`streamer_id`, `total_coins`) VALUES (2, 0), (3, 0);
