package com.livestream.model.vo;

import lombok.Data;

@Data
public class RankingVO {
    private Integer rank;
    private Long streamerId;
    private String streamerName;
    private Long totalGiftCoins;
    private String badge;  // 周榜/月榜/总榜
}
