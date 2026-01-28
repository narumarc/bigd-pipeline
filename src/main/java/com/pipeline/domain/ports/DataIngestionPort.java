package com.pipeline.domain.ports;

import com.pipeline.domain.models.DataRecord;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

public interface DataIngestionPort {
    Stream<DataRecord> ingestBatch();
    CompletableFuture<Void> ingestStream(StreamCallback callback);
    void close();
    
    @FunctionalInterface
    interface StreamCallback {
        void onRecord(DataRecord record);
    }
}