package com.fraudengine.service;

import com.fraudengine.dto.FraudDtos.TransactionEvent;
import com.fraudengine.model.Transaction;
import com.fraudengine.repository.RuleWeightRepository;
import com.fraudengine.repository.TransactionRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class FraudScorerServiceTest {

    private final RedisVelocityService velocityService = mock(RedisVelocityService.class);
    private final RuleWeightRepository ruleWeightRepository = mock(RuleWeightRepository.class);
    private final TransactionRepository transactionRepository = mock(TransactionRepository.class);
    private final FraudScorerService scorer = new FraudScorerService(
            mock(KafkaTemplate.class),
            velocityService,
            ruleWeightRepository,
            transactionRepository);

    @BeforeEach
    void setUp() {
        when(velocityService.getCurrentVelocity(anyString())).thenReturn(0L);
        when(velocityService.getLocationBaseline(anyString())).thenReturn("Mumbai, IN");
        when(velocityService.getAmountBaseline(anyString())).thenReturn(100.0);
        when(ruleWeightRepository.findByRuleName(anyString())).thenReturn(Optional.empty());
    }

    @Test
    void doesNotTreatCurrentTransactionIpAsNew() {
        when(transactionRepository.findTop20ByUserIdOrderByCreatedAtDesc("user-1"))
                .thenReturn(List.of(transaction("txn-current", "198.51.100.10")));

        var result = scorer.score(event());

        assertEquals(0, result.getRiskScore());
        assertFalse(result.getRiskReasons().stream().anyMatch(reason -> reason.startsWith("NEW_IP_ADDRESS")));
    }

    @Test
    void flagsIpNotUsedByEarlierTransactions() {
        when(transactionRepository.findTop20ByUserIdOrderByCreatedAtDesc("user-1"))
                .thenReturn(List.of(transaction("txn-earlier", "198.51.100.10")));

        var result = scorer.score(event());

        assertEquals(20, result.getRiskScore());
        assertTrue(result.getRiskReasons().stream().anyMatch(reason -> reason.startsWith("NEW_IP_ADDRESS")));
    }

    private TransactionEvent event() {
        return TransactionEvent.builder()
                .transactionId("txn-current")
                .userId("user-1")
                .amount(new BigDecimal("100.00"))
                .ipAddress("198.51.100.10")
                .userLocation("Mumbai, IN")
                .build();
    }

    private Transaction transaction(String transactionId, String ipAddress) {
        return Transaction.builder()
                .transactionId(transactionId)
                .ipAddress(ipAddress)
                .build();
    }
}
