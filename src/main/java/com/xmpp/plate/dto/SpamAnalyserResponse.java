package com.xmpp.plate.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;

import java.util.Map;

@Data
@AllArgsConstructor
public class SpamAnalyserResponse {

    @JsonProperty("text")
    private String text;

    @JsonProperty("predicted_class")
    private String predictedClass;

    @JsonProperty("confidence")
    private double confidence;

    @JsonProperty("probabilities")
    private Map<String, Double> probabilities;

    @JsonProperty("processing_time")
    private double processingTime;

    // Utility methods
    public boolean isOffensive() {
        return "OFF".equals(predictedClass);
    }

    @Override
    public String toString() {
        return "OffensiveTextClassificationResponse{" +
                "text='" + text + '\'' +
                ", predictedClass='" + predictedClass + '\'' +
                ", confidence=" + confidence +
                ", probabilities=" + probabilities +
                ", processingTime=" + processingTime +
                '}';
    }
}
