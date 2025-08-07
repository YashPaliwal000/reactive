package com.java.reactive.kafka;

import com.java.reactive.dto.CancelTravelQueryDTO;
import com.java.reactive.model.MatchedAgent;
import com.java.reactive.model.TravelQuery;
import com.java.reactive.service.AgentService;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class AgentConsumer {

    private final AgentService agentService;
    private final KafkaTemplate<String, MatchedAgent> matchedAgentKafkaTemplate;

    // Step 1: Listen to travel-query-topic, match agents, and publish
    @KafkaListener(topics = "travel-query-topic", groupId = "agent-group", containerFactory = "travelQueryKafkaListenerContainerFactory")
    public void listenTravelQuery(TravelQuery query) {
        agentService.matchAgents(query)
                .doOnNext(matched -> {
                    matchedAgentKafkaTemplate.send("agent-matched-topic", matched);
                    System.out.println("Published matched agent to Kafka: " + matched.getAgentName());
                })
                .subscribe();
    }

    // Step 2: Listen to agent-matched-topic
    @KafkaListener(topics = "agent-matched-topic", groupId = "matched-agent-group", containerFactory = "matchedAgentKafkaListenerContainerFactory")
    public void listenMatchedAgent(MatchedAgent matchedAgent) {
        System.out.println("Consumed from agent-matched-topic: " + matchedAgent);
        // Here you can:
        // - Store to DB
        System.out.println("Stored to DB");
        //
        System.out.println("Sending Trip Request to Matched Agent");
        // - Notify user
        System.out.println("Notified user we have found agent");
        // - Call another service
        System.out.println("Called another service");
    }

    @KafkaListener(topics = "cancel-query-topic", groupId = "cancel-agent-group", containerFactory = "cancelQueryDTOConcurrentKafkaListenerContainerFactory")
    public void listenCancelTravelQuery(CancelTravelQueryDTO cancelRequest) {
        System.out.println("Request UserId --"+cancelRequest.getUserId());
        System.out.println("Request Cancelled with reason--"+cancelRequest.getReason());
        System.out.println(("Notify User and Agent"));
        System.out.println(("Refund the money"));
    }
}
