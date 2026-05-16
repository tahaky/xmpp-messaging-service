package com.xmpp.plate.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * DTO for forwarding a message by messageId
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ForwardMessageRequest {

    @NotNull(message = "Message ID is required")
    private Long messageId;

    @NotBlank(message = "From plate number is required")
    private String fromPlateNumber;

    @NotBlank(message = "To plate number is required")
    private String toPlateNumber;
}
