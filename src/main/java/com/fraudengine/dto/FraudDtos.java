package com.fraudengine.dto;

import com.fraudengine.model.Transaction.TransactionStatus;
import jakarta.validation.constraints.*;
import lombok.*;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

public class FraudDtos {

    // ─── Kafka Event: raw transaction coming in ───────────────────────────────
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder
    public static class TransactionEvent {
        private String transactionId;   // UUID
        private String userId;
        private BigDecimal amount;
        private String currency;
        private String merchantId;
        private String merchantCategory;
        private String userLocation;
        private String ipAddress;
        private LocalDateTime timestamp;
    }

    // ─── Kafka Event: transaction after scoring ───────────────────────────────
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder
    public static class ScoredTransactionEvent {
        private String transactionId;
        private String userId;
        private BigDecimal amount;
        private String merchantId;
        private int riskScore;              // 0–100
        private List<String> riskReasons;   // e.g. ["VELOCITY_EXCEEDED","GEO_ANOMALY"]
        private LocalDateTime timestamp;
    }

    // ─── Kafka Event: analyst feedback ───────────────────────────────────────
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder
    public static class FeedbackEvent {
        private String transactionId;
        private String analystId;
        private boolean confirmedFraud;     // true = was fraud, false = false positive
        private String notes;
        private LocalDateTime timestamp;
    }

    // ─── REST: submit a new payment transaction ───────────────────────────────
    @Data
    @NoArgsConstructor
    public static class SubmitTransactionRequest {
        @NotBlank private String userId;
        @NotNull @DecimalMin("0.01") private BigDecimal amount;
        @NotBlank @Size(max=10) private String currency;
        @NotBlank private String merchantId;
        private String merchantCategory;
        private String userLocation;
        private String ipAddress;
    }

    // ─── REST: analyst feedback submission ───────────────────────────────────
    @Data
    @NoArgsConstructor
    public static class FeedbackRequest {
        @NotBlank private String transactionId;
        private boolean confirmedFraud;
        private String notes;
    }

    // ─── REST: transaction response ──────────────────────────────────────────
    @Data
    @AllArgsConstructor
    public static class TransactionResponse {
        private String transactionId;
        private TransactionStatus status;
        private Integer riskScore;
        private String message;
    }

    // ─── REST: dashboard summary ──────────────────────────────────────────────
    @Data
    @AllArgsConstructor
    public static class DashboardSummary {
        private long pendingReview;
        private long blockedToday;
        private long approvedToday;
        private long totalToday;
    }

    // ─── Auth ─────────────────────────────────────────────────────────────────
    @Data
    @NoArgsConstructor
    public static class LoginRequest {
        @NotBlank private String username;
        @NotBlank private String password;
    }

    @Data
    @AllArgsConstructor
    public static class AuthResponse {
        private String token;
        private String username;
        private String role;
    }
}
