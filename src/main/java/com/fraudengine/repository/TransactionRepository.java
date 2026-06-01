package com.fraudengine.repository;

import com.fraudengine.model.Transaction;
import com.fraudengine.model.Transaction.TransactionStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

public interface TransactionRepository extends JpaRepository<Transaction, Long> {

    Optional<Transaction> findByTransactionId(String transactionId);

    List<Transaction> findByUserId(String userId);

    List<Transaction> findByStatus(TransactionStatus status);

    List<Transaction> findByStatusOrderByCreatedAtDesc(TransactionStatus status);

    // Count user's transactions in a time window — used for velocity check
    @Query("SELECT COUNT(t) FROM Transaction t WHERE t.userId = :userId " +
           "AND t.createdAt >= :since")
    long countByUserIdSince(
            @Param("userId") String userId,
            @Param("since") LocalDateTime since);

    // Recent transactions for a user — used to build baseline
    List<Transaction> findTop20ByUserIdOrderByCreatedAtDesc(String userId);

    // Dashboard: all flagged/blocked ordered by risk score descending
    @Query("SELECT t FROM Transaction t WHERE t.status IN ('FLAGGED','BLOCKED') " +
           "ORDER BY t.riskScore DESC")
    List<Transaction> findAllPendingReview();
}
