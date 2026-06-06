package com.example.kafkaconsumer.events;

import java.util.Map;

public record EmailEvent(
        String requestId,
        String tenantId,
        String employeeId, // Added for sub-tenant partitioning
        String recipient,
        String subject,
        String body,
        Map<String, String> metadata
) {
    // Generates a unique, deterministic key for Kafka partitioning
    public String getPartitionKey() {
        return tenantId + ":" + employeeId;
    }
}
