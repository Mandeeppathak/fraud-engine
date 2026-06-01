package com.fraudengine.model;

import jakarta.persistence.*;
import lombok.*;
import java.math.BigDecimal;
import java.time.LocalDateTime;

@Entity
@Table(name = "transactions", indexes = {
    @Index(name = "idx_user_id", columnList = "userId"),
    @Index(name = "idx_status", columnList = "status"),
    @Index(name = "idx_created_at", columnList = "createdAt")
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Transaction {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true, length = 64)
    private String transactionId;       // UUID from client

    @Column(nullable = false, length = 64)
    private String userId;

    @Column(nullable = false, precision = 12, scale = 2)
    private BigDecimal amount;

    @Column(nullable = false, length = 10)
    private String currency;            // USD, INR, EUR

    @Column(nullable = false, length = 100)
    private String merchantId;

    @Column(length = 50)
    private String merchantCategory;    // FOOD, TRAVEL, ELECTRONICS

    @Column(length = 100)
    private String userLocation;        // "Mumbai, IN"

    @Column(length = 100)
    private String ipAddress;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private TransactionStatus status;

    @Column
    private Integer riskScore;          // 0–100, set by Fraud Scorer

    @Column(columnDefinition = "TEXT")
    private String riskReasons;         // JSON array of reasons

    @Column
    private LocalDateTime createdAt;

    @Column
    private LocalDateTime processedAt;

    @PrePersist
    public void prePersist() {
        this.createdAt = LocalDateTime.now();
        if (this.status == null) this.status = TransactionStatus.PENDING;
    }

    public enum TransactionStatus {
        PENDING,        // just received, not yet scored
        APPROVED,       // score < 30, auto-approved
        FLAGGED,        // score 30-70, needs analyst review
        BLOCKED,        // score > 70, auto-blocked
        CONFIRMED_FRAUD,// analyst confirmed it is fraud
        FALSE_POSITIVE  // analyst said it's genuine
    }
}
