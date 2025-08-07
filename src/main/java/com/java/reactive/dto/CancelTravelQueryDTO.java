package com.java.reactive.dto;

import lombok.Data;

@Data
public class CancelTravelQueryDTO {
    private String userId;
    private String reason; // Optional
}
