package com.java.reactive.repository;

import com.java.reactive.model.Agent;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;

@Repository
public interface AgentRepository extends ReactiveMongoRepository<Agent, String> {
    Flux<Agent> findByAvailableTrue();
}
