package com.livestream.model.dto;

import jakarta.validation.constraints.*;
import lombok.Data;

@Data
public class SendGiftRequest {
    @NotNull
    private Long roomId;
    @NotNull
    private Long giftId;
    @Min(1) @Max(99)
    private Integer count = 1;
    /** 客户端生成的幂等键, 防止网络重试导致重复扣款 */
    @NotBlank
    private String idempotentKey;
}
