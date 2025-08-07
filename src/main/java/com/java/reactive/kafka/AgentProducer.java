package com.java.reactive.kafka;

import com.java.reactive.dto.CancelTravelQueryDTO;
import com.java.reactive.model.TravelQuery;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class AgentProducer {

    private final KafkaTemplate<String, TravelQuery> kafkaTemplate;

    private final KafkaTemplate<String, CancelTravelQueryDTO> cancelKafkaTemplate;

    public void sendTravelQuery(TravelQuery query) {
        kafkaTemplate.send("travel-query-topic", query);
    }

    public void sendCancelRequest(CancelTravelQueryDTO cancelRequest) {
        cancelKafkaTemplate.send("cancel-query-topic", cancelRequest);
        System.out.println("Published cancel request for user: " + cancelRequest.getUserId());
    }
}
