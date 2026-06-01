package com.fraudengine.config;

import com.fraudengine.model.RuleWeight;
import com.fraudengine.model.User;
import com.fraudengine.repository.RuleWeightRepository;
import com.fraudengine.repository.UserRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.CommandLineRunner;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
@RequiredArgsConstructor
@Slf4j
public class DataInitializer implements CommandLineRunner {

    private final RuleWeightRepository ruleWeightRepository;
    private final UserRepository userRepository;
    private final PasswordEncoder passwordEncoder;

    @Override
    public void run(String... args) {
        seedRuleWeights();
        seedAdminUser();
    }

    private void seedRuleWeights() {
        if (ruleWeightRepository.count() > 0) return;

        List<RuleWeight> defaults = List.of(
            RuleWeight.builder().ruleName("VELOCITY_CHECK")
                .weight(40).description("Too many transactions in 60 seconds").build(),
            RuleWeight.builder().ruleName("GEO_ANOMALY")
                .weight(35).description("Transaction location differs from usual").build(),
            RuleWeight.builder().ruleName("AMOUNT_ANOMALY")
                .weight(25).description("Amount is 3x+ higher than user's average").build(),
            RuleWeight.builder().ruleName("HIGH_RISK_MERCHANT")
                .weight(20).description("Merchant category is high-risk").build(),
            RuleWeight.builder().ruleName("NEW_DEVICE")
                .weight(15).description("Transaction from an unfamiliar IP").build()
        );
        ruleWeightRepository.saveAll(defaults);
        log.info("Seeded {} default rule weights", defaults.size());
    }

    private void seedAdminUser() {
        if (userRepository.existsByUsername("admin")) return;
        userRepository.save(User.builder()
                .username("admin")
                .password(passwordEncoder.encode("admin123"))
                .role("ADMIN")
                .build());
        userRepository.save(User.builder()
                .username("analyst1")
                .password(passwordEncoder.encode("analyst123"))
                .role("ANALYST")
                .build());
        log.info("Seeded default users: admin / analyst1");
    }
}
