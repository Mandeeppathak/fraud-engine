package com.fraudengine.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

/*
 * WHY THIS IS NEEDED:
 * 1. ObjectMapper is required by DecisionEngineService
 *    for building alert payloads.
 * 2. JavaTimeModule is required to properly serialize
 *    LocalDateTime — without it, LocalDateTime serializes
 *    as an array [2026,5,20,14,30] instead of a readable string.
 */
@Configuration
public class AppConfig {

    @Bean
    @Primary
    public ObjectMapper objectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        // Handle Java 8+ date/time types (LocalDateTime etc.)
        mapper.registerModule(new JavaTimeModule());
        // Write dates as ISO strings, not timestamps
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        return mapper;
    }
}
