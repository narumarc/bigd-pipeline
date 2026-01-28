package com.pipeline.domain.models;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public class DataRecord {
    private final String id;
    private final Map<String, Object> payload;
    private final DataSource source;
    private final Instant timestamp;
    private final RecordStatus status;

    public DataRecord(Map<String, Object> payload, DataSource source) {
        this.id = UUID.randomUUID().toString();
        this.payload = payload;
        this.source = source;
        this.timestamp = Instant.now();
        this.status = RecordStatus.RAW;
    }

    private DataRecord(String id, Map<String, Object> payload, DataSource source, 
                      Instant timestamp, RecordStatus status) {
        this.id = id;
        this.payload = payload;
        this.source = source;
        this.timestamp = timestamp;
        this.status = status;
    }

    public DataRecord withStatus(RecordStatus newStatus) {
        return new DataRecord(id, payload, source, timestamp, newStatus);
    }

    public DataRecord withPayload(Map<String, Object> newPayload) {
        return new DataRecord(id, newPayload, source, timestamp, status);
    }

    // Getters
    public String getId() { return id; }
    public Map<String, Object> getPayload() { return Map.copyOf(payload); }
    public DataSource getSource() { return source; }
    public Instant getTimestamp() { return timestamp; }
    public RecordStatus getStatus() { return status; }

    public enum RecordStatus {
        RAW, VALIDATED, TRANSFORMED, ENRICHED, FAILED
    }
}
