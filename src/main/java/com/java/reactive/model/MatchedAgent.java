package com.java.reactive.model;

import lombok.Data;

@Data
public class MatchedAgent {
    private String agentId;
    private String userId;
    private String agentName;
    private double rating;
}
