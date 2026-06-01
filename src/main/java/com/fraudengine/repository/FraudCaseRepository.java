package com.fraudengine.repository;

import com.fraudengine.model.FraudCase;
import com.fraudengine.model.FraudCase.CaseStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;
import java.util.Optional;

public interface FraudCaseRepository extends JpaRepository<FraudCase, Long> {

    // Correct — navigate through the transaction object to its id
    Optional<FraudCase> findByTransactionId(Long transactionId);

    List<FraudCase> findByStatus(CaseStatus status);

    List<FraudCase> findByAssignedAnalyst(String analyst);
}
