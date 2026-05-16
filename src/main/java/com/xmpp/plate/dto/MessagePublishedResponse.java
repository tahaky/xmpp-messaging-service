package com.xmpp.plate.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Response DTO for message published to Kafka
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class MessagePublishedResponse {
    
    private String messageId;
    private String status;
    private String fromPlate;
    private String toPlate;
}
