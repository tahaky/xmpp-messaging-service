package com.xmpp.plate.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * DTO for sending a message
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class MessageRequest {

    @NotBlank(message = "From plate number is required")
    private String fromPlateNumber;

    @NotBlank(message = "To plate number is required")
    private String toPlateNumber;

    @NotBlank(message = "Message content is required")
    private String messageContent;

    @Builder.Default
    private String messageType = "TEXT";

    @Builder.Default
    @JsonProperty("timestamp")
    private String timestamp = Instant.now().toString();  // ISO8601 format (e.g., "2025-02-10T12:34:56.789Z")


}
