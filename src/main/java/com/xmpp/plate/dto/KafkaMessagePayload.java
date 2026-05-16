package com.xmpp.plate.dto;


import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.List;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class KafkaMessagePayload {

    private String messageId;
    private String fromPlateNumber;
    private String toPlateNumber;
    private String messageContent;
    @Builder.Default
    private String messageType = "TEXT";
    private String decision;
    private List<String> reasonCodes;
    private Double riskScore;
    private String timestamp;
}

