package com.pipeline.application.dto;

import java.time.Instant;
import java.util.Map;

public class DataRecordDTO {
    private String id;
    private Map<String, Object> payload;
    private String source;
    private Instant timestamp;
    private String status;

    // Constructors
    public DataRecordDTO() {}

    public DataRecordDTO(String id, Map<String, Object> payload, String source, 
                        Instant timestamp, String status) {
        this.id = id;
        this.payload = payload;
        this.source = source;
        this.timestamp = timestamp;
        this.status = status;
    }

    // Getters and Setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public Map<String, Object> getPayload() { return payload; }
    public void setPayload(Map<String, Object> payload) { this.payload = payload; }
    
    public String getSource() { return source; }
    public void setSource(String source) { this.source = source; }
    
    public Instant getTimestamp() { return timestamp; }
    public void setTimestamp(Instant timestamp) { this.timestamp = timestamp; }
    
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
}
