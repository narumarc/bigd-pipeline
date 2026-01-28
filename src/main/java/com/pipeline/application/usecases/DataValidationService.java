package com.pipeline.application.usecases;

import com.pipeline.domain.models.DataRecord;

public class DataValidationService {
    
    public boolean validate(DataRecord record) {
        if (record == null || record.getPayload() == null) {
            return false;
        }
        
        // Basic validation rules
        if (record.getPayload().isEmpty()) {
            return false;
        }
        
        // Source-specific validation
        return switch (record.getSource()) {
            case SENSOR_IOT -> validateSensorData(record);
            case KAFKA_STREAM, PUBSUB_STREAM -> validateStreamData(record);
            case BATCH_FILE -> validateBatchData(record);
            default -> true;
        };
    }

    private boolean validateSensorData(DataRecord record) {
        return record.getPayload().containsKey("sensorId") &&
               record.getPayload().containsKey("value");
    }

    private boolean validateStreamData(DataRecord record) {
        return record.getPayload().containsKey("eventType");
    }

    private boolean validateBatchData(DataRecord record) {
        return record.getPayload().size() > 0;
    }
}
