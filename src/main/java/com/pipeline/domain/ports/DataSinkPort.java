package com.pipeline.domain.ports;

import com.pipeline.domain.models.DataRecord;
import java.util.List;
import java.util.concurrent.CompletableFuture;

public interface DataSinkPort {
    CompletableFuture<Void> writeBatch(List<DataRecord> records);
    CompletableFuture<Void> writeStream(DataRecord record);
    void flush();
}
