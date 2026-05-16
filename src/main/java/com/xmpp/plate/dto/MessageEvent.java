package com.xmpp.plate.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * DTO for Kafka message events
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class MessageEvent {
    
    private String messageId;
    private String fromPlateNumber;
    private String toPlateNumber;
    private String messageContent;
    private String messageType;
    
    @Builder.Default
    private LocalDateTime timestamp = LocalDateTime.now();
}
