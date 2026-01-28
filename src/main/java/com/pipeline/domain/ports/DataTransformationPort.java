package com.pipeline.domain.ports;

import com.pipeline.domain.models.DataRecord;
import java.util.List;
import java.util.concurrent.CompletableFuture;

public interface DataTransformationPort {
    List<DataRecord> transformBatch(List<DataRecord> records);
    CompletableFuture<DataRecord> transformAsync(DataRecord record);
}