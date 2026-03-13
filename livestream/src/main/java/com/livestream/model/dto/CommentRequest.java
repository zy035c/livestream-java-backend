package com.livestream.model.dto;

import jakarta.validation.constraints.*;
import lombok.Data;

@Data
public class CommentRequest {
    @NotNull
    private Long roomId;
    @NotBlank @Size(max = 100)
    private String content;
}
