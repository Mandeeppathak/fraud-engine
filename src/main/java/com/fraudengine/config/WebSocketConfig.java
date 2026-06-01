package com.fraudengine.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.simp.config.MessageBrokerRegistry;
import org.springframework.web.socket.config.annotation.*;

@Configuration
@EnableWebSocketMessageBroker
public class WebSocketConfig implements WebSocketMessageBrokerConfigurer {

    /*
     * STOMP over WebSocket:
     * - Clients connect to /ws
     * - Subscribe to /topic/alerts to receive live fraud alerts
     * - We broadcast to /topic/alerts whenever a tx is flagged/blocked
     */

    @Override
    public void configureMessageBroker(MessageBrokerRegistry registry) {
        registry.enableSimpleBroker("/topic");      // destination prefix for broadcasts
        registry.setApplicationDestinationPrefixes("/app"); // prefix for client→server messages
    }

    @Override
    public void registerStompEndpoints(StompEndpointRegistry registry) {
        registry.addEndpoint("/ws")
                .setAllowedOriginPatterns("*")
                .withSockJS();  // fallback for browsers that don't support WebSocket
    }
}
