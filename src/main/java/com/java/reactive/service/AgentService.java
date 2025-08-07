package com.java.reactive.service;

import com.java.reactive.model.Agent;
import com.java.reactive.model.ExternalAgent;
import com.java.reactive.model.MatchedAgent;
import com.java.reactive.model.TravelQuery;
import com.java.reactive.repository.AgentRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

import java.util.Comparator;

@Service
@RequiredArgsConstructor
public class AgentService {

    private final AgentRepository repository;
    private final WebClient webClient;

    public Flux<MatchedAgent> matchAgents(TravelQuery query) {
        Flux<MatchedAgent> internalAgents = repository.findByAvailableTrue()
                .filter(agent -> agent.getDestinations().contains(query.getDestination()))
                .filter(agent -> agent.getMinBudget() <= query.getBudget())
                .sort(Comparator.comparing(Agent::getRating).reversed())
                .map(agent -> {
                    MatchedAgent m = new MatchedAgent();
                    m.setAgentId(agent.getId());
                    m.setUserId(query.getUserId());
                    m.setAgentName(agent.getName());
                    m.setRating(agent.getRating());
                    return m;
                }).onErrorResume(ex-> Flux.empty());

        // fetch from external API (hardcoded "p_9741" for now)
        Flux<MatchedAgent> externalAgents = fetchAgents("p_9741")
                .map(ext -> {
                    MatchedAgent m = new MatchedAgent();
                    m.setAgentId(String.valueOf(ext.getId()));
                    m.setUserId(query.getUserId());
                    m.setAgentName(ext.getCompany_name());
                    m.setRating(ext.getAvg_rating());
                    return m;
                }).onErrorResume(ex -> {
                    System.out.println(ex.getMessage() + " -- " + ex.getCause());
                    return Flux.empty(); // continue with internal agents only
                });

        // Combine both sources (in parallel)
        return Flux.merge(internalAgents, externalAgents)
                .sort(Comparator.comparing(MatchedAgent::getRating).reversed());
    }


    public Flux<Agent> getAllAgents() {
        return repository.findAll();
    }

    public Flux<ExternalAgent> fetchAgents(String destId) {
        return webClient.get()
                .uri(uriBuilder -> uriBuilder
                        .path("/tc/getListedAgents")
                        .queryParam("dest_id", destId)
                        .build())
                .header("Authorization", "Api-Key")
                .retrieve()
                .bodyToFlux(ExternalAgent.class);
    }
}

