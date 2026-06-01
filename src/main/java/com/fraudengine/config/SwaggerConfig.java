package com.fraudengine.config;

import io.swagger.v3.oas.models.*;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.security.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class SwaggerConfig {

    @Bean
    public OpenAPI openAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("Fraud Detection Engine API")
                        .description("""
                            Real-Time Fraud Detection using Kafka + Redis + Spring Boot.
                            
                            Quick start:
                            1. POST /api/auth/login with {username:admin, password:admin123}
                            2. Copy the token → click Authorize → paste as: Bearer <token>
                            3. POST /api/transactions to submit a payment
                            4. GET /api/transactions/{id}/status to see fraud decision
                            5. GET /api/analyst/rule-weights to see adaptive scoring weights
                            """)
                        .version("1.0.0"))
                .addSecurityItem(new SecurityRequirement().addList("BearerAuth"))
                .components(new Components()
                        .addSecuritySchemes("BearerAuth",
                                new SecurityScheme()
                                        .name("BearerAuth")
                                        .type(SecurityScheme.Type.HTTP)
                                        .scheme("bearer")
                                        .bearerFormat("JWT")));
    }
}
