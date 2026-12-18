package com.fraudengine.service;

import com.fraudengine.dto.FraudDtos.*;
import com.fraudengine.model.RuleWeight;
import com.fraudengine.repository.RuleWeightRepository;
import com.fraudengine.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/*
 * THE FRAUD SCORER — the most important service in the system.
 *
 * It listens to "transactions.raw" topic.
 * For every transaction it:
 *   1. Runs 5 fraud detection signals
 *   2. Combines them into a risk score 0–100
 *   3. Attaches the reasons (e.g. ["VELOCITY_EXCEEDED", "GEO_ANOMALY"])
 *   4. Publishes the scored event to "transactions.scored"
 *
 * The scoring weights come from MySQL (RuleWeight table).
 * When analysts provide feedback, those weights get updated.
 * That's the "adaptive" part of the system.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class FraudScorerService {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisVelocityService velocityService;
    private final RuleWeightRepository ruleWeightRepository;
    private final TransactionRepository transactionRepository;

    @Value("${app.kafka.topic.transactions-scored}")
    private String scoredTopic;

    // High-risk merchant categories — these get extra scrutiny
    private static final Set<String> HIGH_RISK_MERCHANTS =
            Set.of("CRYPTO", "GAMBLING", "ADULT", "WIRE_TRANSFER", "GIFT_CARDS");

    // ── Kafka Consumer ────────────────────────────────────────────────────────

    @KafkaListener(
            topics = "${app.kafka.topic.transactions-raw}",
            groupId = "fraud-scorer-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onRawTransaction(TransactionEvent event) {
        log.info("Scoring transaction: {} for user: {}", event.getTransactionId(), event.getUserId());

        try {
            ScoredTransactionEvent scored = score(event);
            kafkaTemplate.send(scoredTopic, event.getUserId(), scored);
            log.info("Transaction {} scored: {}/100 — reasons: {}",
                    event.getTransactionId(), scored.getRiskScore(), scored.getRiskReasons());
        } catch (Exception e) {
            log.error("Error scoring transaction {}: {}", event.getTransactionId(), e.getMessage(), e);
        }
    }

    // ── Scoring Engine ────────────────────────────────────────────────────────

    public ScoredTransactionEvent score(TransactionEvent event) {
        List<String> reasons = new ArrayList<>();
        int totalScore = 0;

        // Signal 1: Velocity check
        int velocityScore = checkVelocity(event.getUserId(), reasons);
        totalScore += velocityScore;

        // Signal 2: Geo anomaly
        int geoScore = checkGeoAnomaly(event.getUserId(), event.getUserLocation(), reasons);
        totalScore += geoScore;

        // Signal 3: Amount anomaly
        int amountScore = checkAmountAnomaly(event.getUserId(), event.getAmount(), reasons);
        totalScore += amountScore;

        // Signal 4: High-risk merchant
        int merchantScore = checkMerchantRisk(event.getMerchantCategory(), reasons);
        totalScore += merchantScore;

        // Signal 5: New IP / device
        int ipScore = checkNewIp(
                event.getTransactionId(), event.getUserId(), event.getIpAddress(), reasons);
        totalScore += ipScore;

        // Cap score at 100
        int finalScore = Math.min(100, totalScore);

        // Update amount baseline in Redis after scoring
        updateAmountBaseline(event.getUserId(), event.getAmount());

        return ScoredTransactionEvent.builder()
                .transactionId(event.getTransactionId())
                .userId(event.getUserId())
                .amount(event.getAmount())
                .merchantId(event.getMerchantId())
                .riskScore(finalScore)
                .riskReasons(reasons)
                .timestamp(LocalDateTime.now())
                .build();
    }

    // ── Signal 1: Velocity ────────────────────────────────────────────────────
    private int checkVelocity(String userId, List<String> reasons) {
        long count = velocityService.getCurrentVelocity(userId);
        if (count > 5) {
            reasons.add("VELOCITY_EXCEEDED (" + count + " tx in window)");
            return getWeight("VELOCITY_CHECK");
        }
        return 0;
    }

    // ── Signal 2: Geo anomaly ─────────────────────────────────────────────────
    private int checkGeoAnomaly(String userId, String currentLocation, List<String> reasons) {
        if (currentLocation == null) return 0;

        String baseline = velocityService.getLocationBaseline(userId);
        if (baseline == null) {
            // No baseline yet — first transaction, not suspicious
            velocityService.updateLocationBaseline(userId, currentLocation);
            return 0;
        }

        // Simple check: extract country code from location string "Mumbai, IN"
        String baselineCountry = extractCountry(baseline);
        String currentCountry  = extractCountry(currentLocation);

        if (baselineCountry != null && !baselineCountry.equalsIgnoreCase(currentCountry)) {
            reasons.add("GEO_ANOMALY (usual: " + baseline + ", current: " + currentLocation + ")");
            return getWeight("GEO_ANOMALY");
        }
        return 0;
    }

    // ── Signal 3: Amount anomaly ──────────────────────────────────────────────
    private int checkAmountAnomaly(String userId, BigDecimal amount, List<String> reasons) {
        double baseline = velocityService.getAmountBaseline(userId);
        if (baseline <= 0) return 0;  // No baseline yet

        double ratio = amount.doubleValue() / baseline;
        if (ratio > 3.0) {
            reasons.add("AMOUNT_ANOMALY (" + String.format("%.1f", ratio) + "x above baseline)");
            return getWeight("AMOUNT_ANOMALY");
        }
        return 0;
    }

    // ── Signal 4: Merchant risk ───────────────────────────────────────────────
    private int checkMerchantRisk(String merchantCategory, List<String> reasons) {
        if (merchantCategory != null &&
                HIGH_RISK_MERCHANTS.contains(merchantCategory.toUpperCase())) {
            reasons.add("HIGH_RISK_MERCHANT (" + merchantCategory + ")");
            return getWeight("HIGH_RISK_MERCHANT");
        }
        return 0;
    }

    // ── Signal 5: New IP ──────────────────────────────────────────────────────
    private int checkNewIp(String transactionId, String userId, String ipAddress, List<String> reasons) {
        if (ipAddress == null) return 0;

        // The current transaction is persisted before its Kafka event is scored.
        long count = transactionRepository
                .findTop20ByUserIdOrderByCreatedAtDesc(userId)
                .stream()
                .filter(t -> !java.util.Objects.equals(transactionId, t.getTransactionId()))
                .filter(t -> ipAddress.equals(t.getIpAddress()))
                .count();

        if (count == 0) {
            reasons.add("NEW_IP_ADDRESS (" + ipAddress + ")");
            return getWeight("NEW_DEVICE");
        }
        return 0;
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    /**
     * Get the current weight for a rule from MySQL.
     * Falls back to a sensible default if rule not found.
     */
    private int getWeight(String ruleName) {
        return ruleWeightRepository.findByRuleName(ruleName)
                .map(RuleWeight::getWeight)
                .orElse(20);  // default weight if rule not seeded
    }

    private String extractCountry(String location) {
        if (location == null) return null;
        // Expects format "City, CC" e.g. "Mumbai, IN"
        String[] parts = location.split(",");
        return parts.length > 1 ? parts[parts.length - 1].trim() : location.trim();
    }

    private void updateAmountBaseline(String userId, BigDecimal newAmount) {
        double existing = velocityService.getAmountBaseline(userId);
        double updated;
        if (existing <= 0) {
            updated = newAmount.doubleValue();
        } else {
            // Rolling average: weight existing baseline more than single new tx
            updated = (existing * 0.8) + (newAmount.doubleValue() * 0.2);
        }
        velocityService.updateAmountBaseline(userId, updated);
    }
}
