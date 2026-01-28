package com.pipeline.presentation;

import com.pipeline.application.dto.PipelineConfigDTO;
import com.pipeline.application.usecases.*;
import com.pipeline.domain.models.DataRecord;
import com.pipeline.infrastructure.factories.AdapterFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;

public class PipelineOrchestrator {
    private static final Logger logger = LoggerFactory.getLogger(PipelineOrchestrator.class);
    
    private final IngestDataUseCase ingestUseCase;
    private final TransformDataUseCase transformUseCase;
    private final StoreDataUseCase storeUseCase;
    private final PipelineConfigDTO config;
    
    public PipelineOrchestrator(PipelineConfigDTO config, AdapterFactory factory) {
        this.config = config;
        
        var ingestionAdapter = factory.createIngestionAdapter(config.getSourceType());
        var transformationAdapter = factory.createTransformationAdapter(
            config.getTransformationType());
        var sinkAdapter = factory.createSinkAdapter(config.getSinkType());
        
        var validationService = new DataValidationService();
        
        this.ingestUseCase = new IngestDataUseCase(ingestionAdapter, validationService);
        this.transformUseCase = new TransformDataUseCase(
            transformationAdapter, 
            factory.getDefaultTransformationRules());
        this.storeUseCase = new StoreDataUseCase(sinkAdapter);
    }

    public void runBatchPipeline() {
        logger.info("Starting batch pipeline: {}", config.getPipelineId());
        
        try {
            // Ingest
            List<DataRecord> ingested = ingestUseCase.executeBatch();
            logger.info("Ingested {} records", ingested.size());
            
            // Transform
            List<DataRecord> transformed = transformUseCase.executeBatch(ingested);
            logger.info("Transformed {} records", transformed.size());
            
            // Store
            storeUseCase.executeBatch(transformed).join();
            logger.info("Batch pipeline completed successfully");
            
        } catch (Exception e) {
            logger.error("Batch pipeline failed", e);
            throw new RuntimeException("Pipeline execution failed", e);
        }
    }

    public CompletableFuture<Void> runStreamPipeline() {
        logger.info("Starting stream pipeline: {}", config.getPipelineId());
        
        ConcurrentLinkedQueue<DataRecord> buffer = new ConcurrentLinkedQueue<>();
        
        return ingestUseCase.executeStream(record -> {
            transformUseCase.executeAsync(record)
                .thenCompose(storeUseCase::executeStream)
                .exceptionally(ex -> {
                    logger.error("Stream processing failed for record: {}", 
                        record.getId(), ex);
                    return null;
                });
        });
    }

    public void shutdown() {
        logger.info("Shutting down pipeline");
        storeUseCase.flush();
    }
}