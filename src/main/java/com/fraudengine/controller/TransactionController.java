package com.fraudengine.controller;

import com.fraudengine.dto.FraudDtos.*;
import com.fraudengine.model.Transaction;
import com.fraudengine.repository.TransactionRepository;
import com.fraudengine.service.TransactionIngestorService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/transactions")
@RequiredArgsConstructor
@Tag(name = "Transactions", description = "Submit payments and check fraud analysis results")
@SecurityRequirement(name = "BearerAuth")
public class TransactionController {

    private final TransactionIngestorService ingestorService;
    private final TransactionRepository transactionRepository;

    @PostMapping
    @Operation(
        summary = "Submit a payment transaction",
        description = """
            Submits a payment for fraud analysis.
            Returns immediately with status=PENDING.
            Fraud scoring happens asynchronously via Kafka.
            Poll GET /api/transactions/{id}/status to see the result.
            
            Test scenarios:
            - Normal tx (score ~0): userId=user1, amount=500, location="Mumbai, IN"
            - Velocity fraud: send 6+ requests for same userId quickly
            - Geo fraud: send from "Mumbai, IN" then "London, UK" for same userId
            - Amount fraud: send 500 first, then 5000 for same userId
            - High risk merchant: merchantCategory=CRYPTO or GAMBLING
            """
    )
    public ResponseEntity<TransactionResponse> submit(
            @Valid @RequestBody SubmitTransactionRequest request) {
        return ResponseEntity.accepted().body(ingestorService.ingest(request));
    }

    @GetMapping("/{transactionId}/status")
    @Operation(
        summary = "Check fraud analysis result",
        description = "Poll this after submitting. Status changes from PENDING → APPROVED/FLAGGED/BLOCKED once Kafka processes it (usually < 1 second)"
    )
    public ResponseEntity<TransactionResponse> getStatus(
            @PathVariable String transactionId) {
        return ResponseEntity.ok(ingestorService.getStatus(transactionId));
    }

    @GetMapping
    @Operation(summary = "List all transactions (admin view)")
    public ResponseEntity<List<Transaction>> listAll() {
        return ResponseEntity.ok(transactionRepository.findAll());
    }

    @GetMapping("/pending-review")
    @Operation(summary = "List flagged and blocked transactions awaiting analyst review")
    public ResponseEntity<List<Transaction>> pendingReview() {
        return ResponseEntity.ok(transactionRepository.findAllPendingReview());
    }

    @GetMapping("/user/{userId}")
    @Operation(summary = "Get all transactions for a specific user")
    public ResponseEntity<List<Transaction>> byUser(@PathVariable String userId) {
        return ResponseEntity.ok(transactionRepository.findByUserId(userId));
    }
}
