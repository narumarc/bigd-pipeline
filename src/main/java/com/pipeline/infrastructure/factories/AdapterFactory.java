package com.pipeline.infrastructure.factories;

import com.pipeline.domain.models.TransformationRule;
import com.pipeline.domain.ports.DataIngestionPort;
import com.pipeline.domain.ports.DataSinkPort;
import com.pipeline.domain.ports.DataTransformationPort;
import com.pipeline.infrastructure.adapters.ingestion.*;
import com.pipeline.infrastructure.adapters.transformation.*;
import com.pipeline.infrastructure.adapters.sink.*;
import com.pipeline.infrastructure.config.PipelineConfiguration;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class AdapterFactory {
    private final PipelineConfiguration config;

    public AdapterFactory(PipelineConfiguration config) {
        this.config = config;
    }

    public DataIngestionPort createIngestionAdapter(String type) {
        return switch (type.toLowerCase()) {
            case "kafka" -> new KafkaIngestionAdapter(
                config.getKafkaProperties(), 
                config.getKafkaTopic());
            case "pubsub" -> new PubSubIngestionAdapter(
                config.getGcpProjectId(), 
                config.getPubSubSubscription());
            case "batch" -> new BatchFileIngestionAdapter(
                config.getBatchInputPath());
            case "sensor" -> new SensorStreamAdapter(
                config.getSensorEndpoint());
            default -> throw new IllegalArgumentException("Unknown source type: " + type);
        };
    }

    public DataTransformationPort createTransformationAdapter(String type) {
        return switch (type.toLowerCase()) {
            case "spark" -> new SparkTransformationAdapter(config.getSparkAppName());
            case "dataflow" -> new DataflowTransformationAdapter(
                config.getGcpProjectId());
            default -> new SparkTransformationAdapter("default-pipeline");
        };
    }

    public DataSinkPort createSinkAdapter(String type) {
        try {
            return switch (type.toLowerCase()) {
                case "hdfs" -> new HdfsSinkAdapter(
                    config.getHdfsUri(), 
                    config.getHdfsBasePath());
                case "bigquery" -> new BigQuerySinkAdapter(
                    config.getGcpProjectId(), 
                    config.getBigQueryDataset());
                case "kafka" -> new KafkaSinkAdapter(
                    config.getKafkaProperties(), 
                    config.getKafkaOutputTopic());
                default -> throw new IllegalArgumentException("Unknown sink type: " + type);
            };
        } catch (Exception e) {
            throw new RuntimeException("Failed to create sink adapter", e);
        }
    }

    public List<TransformationRule> getDefaultTransformationRules() {
        List<TransformationRule> rules = new ArrayList<>();
        
        // Rule 1: Add timestamp
        rules.add(new TransformationRule("add-processing-timestamp", 
            payload -> {
                var updated = new java.util.HashMap<>(payload);
                updated.put("processing_timestamp", System.currentTimeMillis());
                return updated;
            }, 1));
        
        // Rule 2: Sanitize data
        rules.add(new TransformationRule("sanitize-nulls", 
            payload -> {
                var updated = new java.util.HashMap<>(payload);
                updated.replaceAll((k, v) -> v == null ? "" : v);
                return updated;
            }, 2));
        
        // Rule 3: Add metadata
        rules.add(new TransformationRule("add-metadata", 
            payload -> {
                var updated = new java.util.HashMap<>(payload);
                updated.put("pipeline_version", "1.0.0");
                updated.put("environment", config.getEnvironment());
                return updated;
            }, 3));
        
        return rules;
    }
}