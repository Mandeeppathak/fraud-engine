package com.fraudengine.repository;

import com.fraudengine.model.RuleWeight;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.Optional;

public interface RuleWeightRepository extends JpaRepository<RuleWeight, Long> {
    Optional<RuleWeight> findByRuleName(String ruleName);
}
