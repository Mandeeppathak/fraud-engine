package com.fraudengine.service;

import com.fraudengine.dto.FraudDtos.*;
import com.fraudengine.model.FraudCase;
import com.fraudengine.model.FraudCase.CaseStatus;
import com.fraudengine.model.Transaction;
import com.fraudengine.model.Transaction.TransactionStatus;
import com.fraudengine.repository.FraudCaseRepository;
import com.fraudengine.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

@Service
@RequiredArgsConstructor
@Slf4j
public class DecisionEngineService {

    private final TransactionRepository transactionRepository;
    private final FraudCaseRepository fraudCaseRepository;
    private final SimpMessagingTemplate messagingTemplate;

    @Value("${app.fraud.score.auto-approve}")
    private int autoApproveThreshold;

    @Value("${app.fraud.score.auto-block}")
    private int autoBlockThreshold;

    @KafkaListener(
            topics = "${app.kafka.topic.transactions-scored}",
            groupId = "decision-engine-group",
            containerFactory = "scoredContainerFactory"
    )
    @Transactional
    public void onScoredTransaction(ScoredTransactionEvent event) {
        log.info("Decision engine processing: {} score={}",
                event.getTransactionId(), event.getRiskScore());

        Transaction tx = transactionRepository
                .findByTransactionId(event.getTransactionId())
                .orElse(null);

        if (tx == null) {
            log.warn("Transaction {} not found in DB — skipping", event.getTransactionId());
            return;
        }

        if (event.getRiskScore() <= autoApproveThreshold) {
            approve(tx, event);
        } else if (event.getRiskScore() <= autoBlockThreshold) {
            flag(tx, event);
        } else {
            block(tx, event);
        }
    }

    private void approve(Transaction tx, ScoredTransactionEvent event) {
        tx.setStatus(TransactionStatus.APPROVED);
        tx.setRiskScore(event.getRiskScore());
        tx.setProcessedAt(LocalDateTime.now());
        transactionRepository.save(tx);
        log.info("Transaction {} APPROVED (score: {})", tx.getTransactionId(), event.getRiskScore());
    }

    private void flag(Transaction tx, ScoredTransactionEvent event) {
        tx.setStatus(TransactionStatus.FLAGGED);
        tx.setRiskScore(event.getRiskScore());
        tx.setRiskReasons(String.join(", ", event.getRiskReasons()));
        tx.setProcessedAt(LocalDateTime.now());
        transactionRepository.save(tx);

        FraudCase fraudCase = FraudCase.builder()
                .transaction(tx)
                .status(CaseStatus.OPEN)
                .build();
        fraudCaseRepository.save(fraudCase);

        broadcastAlert(tx, event, "FLAGGED");
        log.warn("Transaction {} FLAGGED (score: {})", tx.getTransactionId(), event.getRiskScore());
    }

    private void block(Transaction tx, ScoredTransactionEvent event) {
        tx.setStatus(TransactionStatus.BLOCKED);
        tx.setRiskScore(event.getRiskScore());
        tx.setRiskReasons(String.join(", ", event.getRiskReasons()));
        tx.setProcessedAt(LocalDateTime.now());
        transactionRepository.save(tx);

        FraudCase fraudCase = FraudCase.builder()
                .transaction(tx)
                .status(CaseStatus.OPEN)
                .build();
        fraudCaseRepository.save(fraudCase);

        broadcastAlert(tx, event, "BLOCKED");
        log.error("Transaction {} BLOCKED (score: {})", tx.getTransactionId(), event.getRiskScore());
    }

    private void broadcastAlert(Transaction tx,
                                 ScoredTransactionEvent event,
                                 String decision) {
        Map<String, Object> alert = Map.of(
                "transactionId", tx.getTransactionId(),
                "userId",        tx.getUserId(),
                "amount",        tx.getAmount().toString(),
                "currency",      tx.getCurrency() != null ? tx.getCurrency() : "INR",
                "riskScore",     event.getRiskScore(),
                "decision",      decision,
                "reasons",       event.getRiskReasons() != null
                                     ? event.getRiskReasons()
                                     : List.of(),
                "timestamp",     LocalDateTime.now().toString()
        );
        messagingTemplate.convertAndSend("/topic/alerts", alert);
        log.info("WebSocket alert broadcast for transaction {}", tx.getTransactionId());
    }
}
