package com.java.reactive.controller;

import com.java.reactive.dto.CancelTravelQueryDTO;
import com.java.reactive.kafka.AgentProducer;
import com.java.reactive.model.Agent;
import com.java.reactive.model.TravelQuery;
import com.java.reactive.service.AgentService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
@RequiredArgsConstructor
public class AgentController {

    private final AgentService agentService;
    private final AgentProducer producer;

    @PostMapping("/query")
    public Mono<String> handleQuery(@RequestBody TravelQuery query) {
        producer.sendTravelQuery(query);
        return Mono.just("Travel query submitted.");
    }

    @PostMapping("/cancel-request")
    public ResponseEntity<String> cancelTravelRequest(@RequestBody CancelTravelQueryDTO cancelRequest) {
        producer.sendCancelRequest(cancelRequest);
        return ResponseEntity.ok("Cancel request submitted.");
    }

    @GetMapping("/agents")
    public Flux<Agent> allAgents() {
        return agentService.getAllAgents();
    }
}
