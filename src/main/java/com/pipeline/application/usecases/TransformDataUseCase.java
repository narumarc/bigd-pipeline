package com.pipeline.application.usecases;

import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.models.TransformationRule;
import com.pipeline.domain.ports.DataTransformationPort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

public class TransformDataUseCase {
    private static final Logger logger = LoggerFactory.getLogger(TransformDataUseCase.class);
    private final DataTransformationPort transformationPort;
    private final List<TransformationRule> rules;

    public TransformDataUseCase(DataTransformationPort transformationPort, 
                               List<TransformationRule> rules) {
        this.transformationPort = transformationPort;
        this.rules = rules.stream()
            .sorted(Comparator.comparingInt(TransformationRule::getPriority))
            .collect(Collectors.toList());
    }

    public List<DataRecord> executeBatch(List<DataRecord> records) {
        logger.info("Transforming batch of {} records", records.size());
        
        List<DataRecord> transformed = records.stream()
            .map(this::applyRules)
            .collect(Collectors.toList());
        
        return transformationPort.transformBatch(transformed);
    }

    public CompletableFuture<DataRecord> executeAsync(DataRecord record) {
        DataRecord withRules = applyRules(record);
        return transformationPort.transformAsync(withRules);
    }

    private DataRecord applyRules(DataRecord record) {
        DataRecord current = record;
        
        for (TransformationRule rule : rules) {
            var transformed = rule.apply(current.getPayload());
            current = current.withPayload(transformed);
        }
        
        return current.withStatus(DataRecord.RecordStatus.TRANSFORMED);
    }
}