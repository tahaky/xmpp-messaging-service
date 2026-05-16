package com.xmpp.plate.dto;

import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class SpamAnalyserRequest {
    private String text;
}
