package com.pipeline.application.usecases;

import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.ports.DataIngestionPort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired; 
import org.springframework.stereotype.Service; 

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

@Service  
public class IngestDataUseCase {
    private static final Logger logger = LoggerFactory.getLogger(IngestDataUseCase.class);
    private final DataIngestionPort ingestionPort;
    private final DataValidationService validationService;
 @Autowired
    public IngestDataUseCase(DataIngestionPort ingestionPort, 
                            DataValidationService validationService) {
        this.ingestionPort = ingestionPort;
        this.validationService = validationService;
    }

    public List<DataRecord> executeBatch() {
        logger.info("Starting batch ingestion");
        
        List<DataRecord> records = ingestionPort.ingestBatch()
            .filter(validationService::validate)
            .map(record -> record.withStatus(DataRecord.RecordStatus.VALIDATED))
            .collect(Collectors.toList());
        
        logger.info("Ingested {} records", records.size());
        return records;
    }

    public CompletableFuture<Void> executeStream(StreamConsumer consumer) {
        logger.info("Starting stream ingestion");
        
        return ingestionPort.ingestStream(record -> {
            if (validationService.validate(record)) {
                DataRecord validated = record.withStatus(DataRecord.RecordStatus.VALIDATED);
                consumer.consume(validated);
            } else {
                logger.warn("Invalid record rejected: {}", record.getId());
            }
        });
    }

    @FunctionalInterface
    public interface StreamConsumer {
        void consume(DataRecord record);
    }
}
