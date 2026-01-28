package com.pipeline.application.usecases;

import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.ports.DataSinkPort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CompletableFuture;

public class StoreDataUseCase {
    private static final Logger logger = LoggerFactory.getLogger(StoreDataUseCase.class);
    private final DataSinkPort sinkPort;

    public StoreDataUseCase(DataSinkPort sinkPort) {
        this.sinkPort = sinkPort;
    }

    public CompletableFuture<Void> executeBatch(List<DataRecord> records) {
        logger.info("Storing batch of {} records", records.size());
        return sinkPort.writeBatch(records)
            .thenRun(() -> logger.info("Batch stored successfully"));
    }

    public CompletableFuture<Void> executeStream(DataRecord record) {
        return sinkPort.writeStream(record)
            .thenRun(() -> logger.debug("Record {} stored", record.getId()));
    }

    public void flush() {
        sinkPort.flush();
    }
}