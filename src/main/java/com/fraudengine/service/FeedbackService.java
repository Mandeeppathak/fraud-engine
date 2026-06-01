package com.fraudengine.service;

import com.fraudengine.dto.FraudDtos.*;
import com.fraudengine.model.FraudCase;
import com.fraudengine.model.FraudCase.CaseStatus;
import com.fraudengine.model.RuleWeight;
import com.fraudengine.model.Transaction;
import com.fraudengine.model.Transaction.TransactionStatus;
import com.fraudengine.repository.FraudCaseRepository;
import com.fraudengine.repository.RuleWeightRepository;
import com.fraudengine.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

/*
 * THE FEEDBACK LOOP — what makes this system "adaptive".
 *
 * When an analyst reviews a flagged transaction:
 *   - "Confirmed Fraud"  → the system was RIGHT to flag it
 *                        → increase the weights of the signals that fired
 *   - "False Positive"   → the system was WRONG to flag it
 *                        → decrease the weights of those signals
 *
 * Over time the system gets smarter — no code changes needed.
 * This is the same principle behind how Netflix improves
 * recommendations and how spam filters improve over time.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class FeedbackService {

    private final TransactionRepository transactionRepository;
    private final FraudCaseRepository fraudCaseRepository;
    private final RuleWeightRepository ruleWeightRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topic.feedback}")
    private String feedbackTopic;

    /**
     * Called from REST controller when analyst submits feedback.
     * Publishes a FeedbackEvent to Kafka.
     */
    public void submitFeedback(FeedbackRequest request, String analystId) {
        Transaction tx = transactionRepository
                .findByTransactionId(request.getTransactionId())
                .orElseThrow(() -> new RuntimeException(
                        "Transaction not found: " + request.getTransactionId()));

        FeedbackEvent event = FeedbackEvent.builder()
                .transactionId(request.getTransactionId())
                .analystId(analystId)
                .confirmedFraud(request.isConfirmedFraud())
                .notes(request.getNotes())
                .timestamp(LocalDateTime.now())
                .build();

        kafkaTemplate.send(feedbackTopic, request.getTransactionId(), event);
        log.info("Feedback submitted for transaction {} by analyst {}: fraud={}",
                request.getTransactionId(), analystId, request.isConfirmedFraud());
    }

    /**
     * Kafka consumer — processes analyst feedback and updates rule weights.
     */
    @KafkaListener(
            topics = "${app.kafka.topic.feedback}",
            groupId = "feedback-processor-group",
            containerFactory = "feedbackContainerFactory"
    )
    @Transactional
    public void onFeedback(FeedbackEvent event) {
        log.info("Processing feedback for transaction {}: confirmedFraud={}",
                event.getTransactionId(), event.isConfirmedFraud());

        Transaction tx = transactionRepository
                .findByTransactionId(event.getTransactionId())
                .orElse(null);

        if (tx == null) return;

        // Update transaction status
        tx.setStatus(event.isConfirmedFraud()
                ? TransactionStatus.CONFIRMED_FRAUD
                : TransactionStatus.FALSE_POSITIVE);
        transactionRepository.save(tx);

        // Update the related fraud case
        fraudCaseRepository.findByTransactionId(tx.getId()).ifPresent(fraudCase -> {
            fraudCase.setStatus(event.isConfirmedFraud()
                    ? CaseStatus.RESOLVED_FRAUD
                    : CaseStatus.RESOLVED_GENUINE);
            fraudCase.setAnalystNotes(event.getNotes());
            fraudCase.setAssignedAnalyst(event.getAnalystId());
            fraudCase.setResolvedAt(LocalDateTime.now());
            fraudCaseRepository.save(fraudCase);
        });

        // Adapt rule weights based on feedback
        if (tx.getRiskReasons() != null) {
            adaptWeights(tx.getRiskReasons(), event.isConfirmedFraud());
        }
    }

    /**
     * The adaptive learning part.
     *
     * If fraud confirmed → the signals that fired were correct → increase weights (up to 50)
     * If false positive  → the signals were too sensitive → decrease weights (min 5)
     */
    private void adaptWeights(String riskReasonsStr, boolean confirmedFraud) {
        // riskReasons is stored as "VELOCITY_EXCEEDED (...), GEO_ANOMALY (...)"
        List<String> allRules = List.of(
                "VELOCITY_CHECK", "GEO_ANOMALY", "AMOUNT_ANOMALY",
                "HIGH_RISK_MERCHANT", "NEW_DEVICE");

        for (String ruleName : allRules) {
            // Check if this rule fired for this transaction
            boolean ruleFired = riskReasonsStr.toUpperCase().contains(
                    ruleName.replace("_CHECK", "").replace("_DEVICE", "_IP"));

            if (!ruleFired) continue;

            ruleWeightRepository.findByRuleName(ruleName).ifPresent(rule -> {
                int currentWeight = rule.getWeight();
                int newWeight;

                if (confirmedFraud) {
                    // Rule was right — small increase (max 50)
                    newWeight = Math.min(50, currentWeight + 2);
                    log.info("Rule {} weight increased: {} → {}", ruleName, currentWeight, newWeight);
                } else {
                    // False positive — rule was too aggressive — small decrease (min 5)
                    newWeight = Math.max(5, currentWeight - 1);
                    log.info("Rule {} weight decreased: {} → {}", ruleName, currentWeight, newWeight);
                }

                rule.setWeight(newWeight);
                ruleWeightRepository.save(rule);
            });
        }
    }
}
