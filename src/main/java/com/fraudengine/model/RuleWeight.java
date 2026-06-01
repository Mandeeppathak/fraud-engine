package com.fraudengine.model;

import jakarta.persistence.*;
import lombok.*;
import java.time.LocalDateTime;

@Entity
@Table(name = "rule_weights")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class RuleWeight {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true, length = 64)
    private String ruleName;        // "VELOCITY_CHECK", "GEO_ANOMALY", etc.

    @Column(nullable = false)
    private Integer weight;         // 0–100, how much this rule contributes

    @Column(columnDefinition = "TEXT")
    private String description;

    @Column
    private LocalDateTime lastUpdated;

    @PrePersist
    @PreUpdate
    public void touch() {
        this.lastUpdated = LocalDateTime.now();
    }
}
