package com.pipeline;

import com.pipeline.application.dto.PipelineConfigDTO;
import com.pipeline.infrastructure.config.PipelineConfiguration;
import com.pipeline.infrastructure.factories.AdapterFactory;
import com.pipeline.presentation.PipelineOrchestrator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Main {
    private static final Logger logger = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        logger.info("Starting Big Data Pipeline Application");

        try {
            // Load configuration
            PipelineConfiguration config = loadConfiguration(args);
            
            // Create pipeline config DTO
            PipelineConfigDTO pipelineConfig = createPipelineConfig(args);
            
            // Initialize factory
            AdapterFactory factory = new AdapterFactory(config);
            
            // Create orchestrator
            PipelineOrchestrator orchestrator = new PipelineOrchestrator(
                pipelineConfig, 
                factory
            );
            
            // Determine pipeline mode
            String mode = args.length > 0 ? args[0] : "batch";
            
            if ("stream".equalsIgnoreCase(mode)) {
                logger.info("Running in STREAM mode");
                orchestrator.runStreamPipeline().join();
            } else {
                logger.info("Running in BATCH mode");
                orchestrator.runBatchPipeline();
            }
            
            // Graceful shutdown
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                logger.info("Shutdown signal received");
                orchestrator.shutdown();
            }));
            
        } catch (Exception e) {
            logger.error("Pipeline failed", e);
            System.exit(1);
        }
    }

    private static PipelineConfiguration loadConfiguration(String[] args) {
        PipelineConfiguration config = new PipelineConfiguration();
        
        // Load from environment or config file
        config.setEnvironment(getEnvOrDefault("ENVIRONMENT", "development"));
        config.setGcpProjectId(getEnvOrDefault("GCP_PROJECT_ID", "my-project"));
        config.setKafkaTopic(getEnvOrDefault("KAFKA_TOPIC", "input-topic"));
        config.setKafkaOutputTopic(getEnvOrDefault("KAFKA_OUTPUT_TOPIC", "output-topic"));
        config.setPubSubSubscription(getEnvOrDefault("PUBSUB_SUBSCRIPTION", "my-subscription"));
        config.setBatchInputPath(getEnvOrDefault("BATCH_INPUT_PATH", "/data/input"));
        config.setSensorEndpoint(getEnvOrDefault("SENSOR_ENDPOINT", "http://localhost:8080/sensor"));
        config.setHdfsUri(getEnvOrDefault("HDFS_URI", "hdfs://localhost:9000"));
        config.setHdfsBasePath(getEnvOrDefault("HDFS_BASE_PATH", "/pipeline/output"));
        config.setBigQueryDataset(getEnvOrDefault("BIGQUERY_DATASET", "pipeline_data"));
        
        return config;
    }

    private static PipelineConfigDTO createPipelineConfig(String[] args) {
        PipelineConfigDTO config = new PipelineConfigDTO();
        config.setPipelineId("pipeline-" + System.currentTimeMillis());
        config.setSourceType(getEnvOrDefault("SOURCE_TYPE", "kafka"));
        config.setTransformationType(getEnvOrDefault("TRANSFORMATION_TYPE", "spark"));
        config.setSinkType(getEnvOrDefault("SINK_TYPE", "hdfs"));
        config.setEnableValidation(true);
        config.setBatchSize(1000);
        config.setTimeoutMs(30000);
        
        return config;
    }

    private static String getEnvOrDefault(String key, String defaultValue) {
        String value = System.getenv(key);
        return value != null ? value : defaultValue;
    }
}
