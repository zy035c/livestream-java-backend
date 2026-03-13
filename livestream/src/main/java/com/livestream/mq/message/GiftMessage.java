package com.livestream.mq.message;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.LocalDateTime;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class GiftMessage implements Serializable {
    private Long senderId;
    private Long streamerId;
    private Long roomId;
    private String giftName;
    private String giftIcon;
    private Integer count;
    private Long coinAmount;
    private LocalDateTime sentAt = LocalDateTime.now();

    public GiftMessage(Long senderId, Long streamerId, Long roomId,
                       String giftName, String giftIcon, Integer count, Long coinAmount) {
        this.senderId = senderId;
        this.streamerId = streamerId;
        this.roomId = roomId;
        this.giftName = giftName;
        this.giftIcon = giftIcon;
        this.count = count;
        this.coinAmount = coinAmount;
    }
}
