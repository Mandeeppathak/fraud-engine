package com.fraudengine.controller;

import com.fraudengine.dto.FraudDtos.*;
import com.fraudengine.model.FraudCase;
import com.fraudengine.model.RuleWeight;
import com.fraudengine.model.Transaction;
import com.fraudengine.model.Transaction.TransactionStatus;
import com.fraudengine.repository.FraudCaseRepository;
import com.fraudengine.repository.RuleWeightRepository;
import com.fraudengine.repository.TransactionRepository;
import com.fraudengine.service.FeedbackService;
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
import java.util.Map;

@RestController
@RequestMapping("/api/analyst")
@RequiredArgsConstructor
@Tag(name = "Analyst Dashboard", description = "Review flagged transactions and submit feedback")
@SecurityRequirement(name = "BearerAuth")
public class AnalystController {

    private final FeedbackService feedbackService;
    private final FraudCaseRepository fraudCaseRepository;
    private final RuleWeightRepository ruleWeightRepository;
    private final TransactionRepository transactionRepository;

    @PostMapping("/feedback")
    @Operation(
        summary = "Submit analyst feedback on a flagged transaction",
        description = """
            This is the ADAPTIVE LEARNING endpoint.
            - confirmedFraud=true  → system was right, rule weights increase slightly
            - confirmedFraud=false → false positive, rule weights decrease slightly
            Over many feedbacks the system becomes more accurate automatically.
            """
    )
    public ResponseEntity<?> submitFeedback(
            @Valid @RequestBody FeedbackRequest request,
            @AuthenticationPrincipal UserDetails analyst) {
        feedbackService.submitFeedback(request, analyst.getUsername());
        return ResponseEntity.ok(Map.of(
                "message", "Feedback received. Rule weights will be updated.",
                "transactionId", request.getTransactionId(),
                "confirmedFraud", request.isConfirmedFraud()
        ));
    }

    @GetMapping("/cases")
    @Operation(summary = "List all open fraud cases")
    public ResponseEntity<List<FraudCase>> openCases() {
        return ResponseEntity.ok(
                fraudCaseRepository.findByStatus(FraudCase.CaseStatus.OPEN));
    }

    @GetMapping("/rule-weights")
    @Operation(
        summary = "View current rule weights",
        description = "Shows how much each fraud signal contributes to the risk score. Weights adapt over time based on analyst feedback."
    )
    public ResponseEntity<List<RuleWeight>> getRuleWeights() {
        return ResponseEntity.ok(ruleWeightRepository.findAll());
    }

    @GetMapping("/dashboard")
    @Operation(summary = "Dashboard summary statistics")
    public ResponseEntity<DashboardSummary> dashboard() {
        long pendingReview = transactionRepository
                .findAllPendingReview().size();
        long blocked = transactionRepository
                .findByStatus(TransactionStatus.BLOCKED).size();
        long approved = transactionRepository
                .findByStatus(TransactionStatus.APPROVED).size();
        long total = transactionRepository.count();

        return ResponseEntity.ok(new DashboardSummary(
                pendingReview, blocked, approved, total));
    }
}
