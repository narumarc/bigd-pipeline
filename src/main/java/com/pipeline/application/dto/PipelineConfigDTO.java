package com.pipeline.application.dto;

public class PipelineConfigDTO {
    private String pipelineId;
    private String sourceType;
    private String transformationType;
    private String sinkType;
    private boolean enableValidation;
    private int batchSize;
    private long timeoutMs;

    // Getters and Setters
    public String getPipelineId() { return pipelineId; }
    public void setPipelineId(String pipelineId) { this.pipelineId = pipelineId; }
    
    public String getSourceType() { return sourceType; }
    public void setSourceType(String sourceType) { this.sourceType = sourceType; }
    
    public String getTransformationType() { return transformationType; }
    public void setTransformationType(String transformationType) { 
        this.transformationType = transformationType; 
    }
    
    public String getSinkType() { return sinkType; }
    public void setSinkType(String sinkType) { this.sinkType = sinkType; }
    
    public boolean isEnableValidation() { return enableValidation; }
    public void setEnableValidation(boolean enableValidation) { 
        this.enableValidation = enableValidation; 
    }
    
    public int getBatchSize() { return batchSize; }
    public void setBatchSize(int batchSize) { this.batchSize = batchSize; }
    
    public long getTimeoutMs() { return timeoutMs; }
    public void setTimeoutMs(long timeoutMs) { this.timeoutMs = timeoutMs; }
}