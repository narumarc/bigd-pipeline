package com.pipeline.infrastructure.adapters.ingestion;

import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.models.DataSource;
import com.pipeline.domain.ports.DataIngestionPort;

import java.io.BufferedReader;
import java.io.FileReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

public class BatchFileIngestionAdapter implements DataIngestionPort {
    private final String inputPath;

    public BatchFileIngestionAdapter(String inputPath) {
        this.inputPath = inputPath;
    }

    @Override
    public Stream<DataRecord> ingestBatch() {
        try {
            return Files.walk(Paths.get(inputPath))
                .filter(Files::isRegularFile)
                .filter(p -> p.toString().endsWith(".json") || 
                           p.toString().endsWith(".csv"))
                .flatMap(this::readFile);
        } catch (Exception e) {
            throw new RuntimeException("Batch file ingestion failed", e);
        }
    }

    @Override
    public CompletableFuture<Void> ingestStream(StreamCallback callback) {
        return CompletableFuture.runAsync(() -> 
            ingestBatch().forEach(callback::onRecord));
    }

    private Stream<DataRecord> readFile(Path path) {
        try {
            BufferedReader reader = new BufferedReader(new FileReader(path.toFile()));
            return reader.lines()
                .map(line -> parseLineToRecord(line, path.getFileName().toString()));
        } catch (Exception e) {
            throw new RuntimeException("Failed to read file: " + path, e);
        }
    }

    private DataRecord parseLineToRecord(String line, String fileName) {
        Map<String, Object> payload = new HashMap<>();
        payload.put("raw_data", line);
        payload.put("source_file", fileName);
        payload.put("ingestion_time", System.currentTimeMillis());
        
        return new DataRecord(payload, DataSource.BATCH_FILE);
    }

    @Override
    public void close() {
        // No resources to close for file-based ingestion
    }
}
