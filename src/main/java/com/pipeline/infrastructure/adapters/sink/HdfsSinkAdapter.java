package com.pipeline.infrastructure.adapters.sink;

import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.ports.DataSinkPort;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.util.List;
import java.util.concurrent.CompletableFuture;

public class HdfsSinkAdapter implements DataSinkPort {
    private final FileSystem hdfs;
    private final String basePath;

    public HdfsSinkAdapter(String hdfsUri, String basePath) throws Exception {
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", hdfsUri);
        this.hdfs = FileSystem.get(conf);
        this.basePath = basePath;
    }

    @Override
    public CompletableFuture<Void> writeBatch(List<DataRecord> records) {
        return CompletableFuture.runAsync(() -> {
            try {
                String fileName = String.format("%s/batch_%d.json", 
                    basePath, System.currentTimeMillis());
                Path path = new Path(fileName);
                
                try (BufferedWriter writer = new BufferedWriter(
                        new OutputStreamWriter(hdfs.create(path)))) {
                    for (DataRecord record : records) {
                        writer.write(recordToJson(record));
                        writer.newLine();
                    }
                }
            } catch (Exception e) {
                throw new RuntimeException("HDFS write failed", e);
            }
        });
    }

    @Override
    public CompletableFuture<Void> writeStream(DataRecord record) {
        return writeBatch(List.of(record));
    }

    @Override
    public void flush() {
        // HDFS auto-flushes on close
    }

    private String recordToJson(DataRecord record) {
        // Convert to JSON (using Jackson or similar)
        return String.format("{\"id\":\"%s\",\"data\":%s}", 
            record.getId(), record.getPayload());
    }
}