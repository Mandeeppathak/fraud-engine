package com.fraudengine.service;

import com.fraudengine.dto.FraudDtos.*;
import com.fraudengine.model.Transaction;
import com.fraudengine.model.Transaction.TransactionStatus;
import com.fraudengine.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/*
 * WHAT THIS SERVICE DOES — in plain steps:
 *
 * 1. Receives the payment request from the REST controller
 * 2. Generates a unique transaction ID
 * 3. Saves the transaction to MySQL with status = PENDING
 * 4. Builds a TransactionEvent (the Kafka message payload)
 * 5. Publishes it to the "transactions.raw" Kafka topic
 *    → uses userId as the message KEY so all events for
 *      one user always go to the same partition (ordering guarantee)
 * 6. Returns immediately — does NOT wait for fraud scoring
 *
 * This is the "fire and forget" pattern — the REST API is
 * fast because it doesn't block on scoring. Scoring happens
 * asynchronously via Kafka consumers.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class TransactionIngestorService {

    private final TransactionRepository transactionRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisVelocityService velocityService;

    @Value("${app.kafka.topic.transactions-raw}")
    private String rawTopic;

    public TransactionResponse ingest(SubmitTransactionRequest request) {

        // Step 1: Generate transaction ID
        String txnId = "txn-" + UUID.randomUUID().toString().substring(0, 8);

        // Step 2: Save to MySQL as PENDING
        Transaction transaction = Transaction.builder()
                .transactionId(txnId)
                .userId(request.getUserId())
                .amount(request.getAmount())
                .currency(request.getCurrency())
                .merchantId(request.getMerchantId())
                .merchantCategory(request.getMerchantCategory())
                .userLocation(request.getUserLocation())
                .ipAddress(request.getIpAddress())
                .status(TransactionStatus.PENDING)
                .build();
        transactionRepository.save(transaction);

        // Step 3: Increment velocity counter in Redis
        long velocityCount = velocityService.incrementAndGetVelocity(request.getUserId());
        log.debug("User {} velocity: {} transactions in window", request.getUserId(), velocityCount);

        // Step 4: Update location baseline in Redis (first-time users get a baseline set)
        if (request.getUserLocation() != null) {
            String existingLocation = velocityService.getLocationBaseline(request.getUserId());
            if (existingLocation == null) {
                // First time we see this user — set their location as baseline
                velocityService.updateLocationBaseline(request.getUserId(), request.getUserLocation());
            }
        }

        // Step 5: Build Kafka event payload
        TransactionEvent event = TransactionEvent.builder()
                .transactionId(txnId)
                .userId(request.getUserId())
                .amount(request.getAmount())
                .currency(request.getCurrency())
                .merchantId(request.getMerchantId())
                .merchantCategory(request.getMerchantCategory())
                .userLocation(request.getUserLocation())
                .ipAddress(request.getIpAddress())
                .timestamp(LocalDateTime.now())
                .build();

        // Step 6: Publish to Kafka
        // KEY = userId → ensures all events for same user go to same partition
        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(rawTopic, request.getUserId(), event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish transaction {} to Kafka: {}",
                        txnId, ex.getMessage());
            } else {
                log.info("Published transaction {} to topic {} partition {}",
                        txnId,
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition());
            }
        });

        return new TransactionResponse(
                txnId,
                TransactionStatus.PENDING,
                null,
                "Transaction received. Fraud analysis in progress."
        );
    }

    public TransactionResponse getStatus(String transactionId) {
        Transaction tx = transactionRepository.findByTransactionId(transactionId)
                .orElseThrow(() -> new RuntimeException("Transaction not found: " + transactionId));

        return new TransactionResponse(
                tx.getTransactionId(),
                tx.getStatus(),
                tx.getRiskScore(),
                "Transaction status retrieved."
        );
    }
}
