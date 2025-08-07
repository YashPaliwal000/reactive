package com.java.reactive.model;

import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.util.List;

@Data
@Document(collection = "agents")
@RequiredArgsConstructor
public class Agent {
    @Id
    private String id;
    private String name;
    private List<String> destinations;
    private double minBudget;
    private double rating;
    private boolean available;

    public Agent(String name, List<String> destinations, boolean available, int minBudget, double rating) {
        this.name = name;
        this.destinations = destinations;
        this.minBudget = minBudget;
        this.rating = rating;
        this.available = available;
    }
}
