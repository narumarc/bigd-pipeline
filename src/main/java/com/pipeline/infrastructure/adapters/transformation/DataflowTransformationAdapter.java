package com.pipeline.infrastructure.adapters.transformation;

import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.ports.DataTransformationPort;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;

import java.util.List;
import java.util.concurrent.CompletableFuture;

public class DataflowTransformationAdapter implements DataTransformationPort {
    private final String projectId;
    private final Pipeline pipeline;

    public DataflowTransformationAdapter(String projectId) {
        this.projectId = projectId;
        PipelineOptions options = PipelineOptionsFactory.create();
        this.pipeline = Pipeline.create(options);
    }

    @Override
    public List<DataRecord> transformBatch(List<DataRecord> records) {
        // For Dataflow, we'd typically use PCollection
        // This is a simplified implementation
        return records.stream()
            .map(this::transformRecord)
            .toList();
    }

    @Override
    public CompletableFuture<DataRecord> transformAsync(DataRecord record) {
        return CompletableFuture.supplyAsync(() -> transformRecord(record));
    }

    private DataRecord transformRecord(DataRecord record) {
        var transformed = new java.util.HashMap<>(record.getPayload());
        transformed.put("dataflow_processed", true);
        transformed.put("project_id", projectId);
        
        return record.withPayload(transformed)
                    .withStatus(DataRecord.RecordStatus.TRANSFORMED);
    }

    // DoFn for Apache Beam pipeline
    static class TransformDoFn extends DoFn<DataRecord, DataRecord> {
        @ProcessElement
        public void processElement(@Element DataRecord record, 
                                  OutputReceiver<DataRecord> out) {
            var transformed = new java.util.HashMap<>(record.getPayload());
            transformed.put("beam_processed", true);
            out.output(record.withPayload(transformed));
        }
    }
}