package com.java.reactive.config;

import com.java.reactive.model.Agent;
import com.java.reactive.repository.AgentRepository;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Flux;

import java.util.List;

@Configuration
public class DataLoader {

    @Bean
    CommandLineRunner initAgents(AgentRepository agentRepo) {
        return args -> {
            agentRepo.deleteAll()
                    .thenMany(Flux.just(
                            new Agent( "Alice", List.of("Delhi", "Mumbai"), true, 5000, 4.5),
                            new Agent("Bob", List.of("Bangalore"), true, 3000, 4.2),
                            new Agent("Charlie", List.of("Delhi"), false, 7000, 3.9)
                    ))
                    .flatMap(agentRepo::save)
                    .subscribe(System.out::println);
        };
    }
}

