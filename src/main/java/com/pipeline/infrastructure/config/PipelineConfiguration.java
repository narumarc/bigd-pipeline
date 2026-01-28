package com.pipeline.infrastructure.config;

import java.util.Properties;

public class PipelineConfiguration {
    private String environment;
    private String sparkAppName;
    private String gcpProjectId;
    private String kafkaTopic;
    private String kafkaOutputTopic;
    private String pubSubSubscription;
    private String batchInputPath;
    private String sensorEndpoint;
    private String hdfsUri;
    private String hdfsBasePath;
    private String bigQueryDataset;
    private Properties kafkaProperties;

    // Constructor
    public PipelineConfiguration() {
        this.kafkaProperties = new Properties();
        loadDefaults();
    }

    private void loadDefaults() {
        this.environment = "development";
        this.sparkAppName = "DataPipeline";
        this.kafkaProperties.setProperty("bootstrap.servers", "localhost:9092");
        this.kafkaProperties.setProperty("group.id", "pipeline-consumer-group");
    }

    // Getters
    public String getEnvironment() { return environment; }
    public String getSparkAppName() { return sparkAppName; }
    public String getGcpProjectId() { return gcpProjectId; }
    public String getKafkaTopic() { return kafkaTopic; }
    public String getKafkaOutputTopic() { return kafkaOutputTopic; }
    public String getPubSubSubscription() { return pubSubSubscription; }
    public String getBatchInputPath() { return batchInputPath; }
    public String getSensorEndpoint() { return sensorEndpoint; }
    public String getHdfsUri() { return hdfsUri; }
    public String getHdfsBasePath() { return hdfsBasePath; }
    public String getBigQueryDataset() { return bigQueryDataset; }
    public Properties getKafkaProperties() { return kafkaProperties; }

    // Setters
    public void setEnvironment(String environment) { this.environment = environment; }
    public void setSparkAppName(String sparkAppName) { this.sparkAppName = sparkAppName; }
    public void setGcpProjectId(String gcpProjectId) { this.gcpProjectId = gcpProjectId; }
    public void setKafkaTopic(String kafkaTopic) { this.kafkaTopic = kafkaTopic; }
    public void setKafkaOutputTopic(String topic) { this.kafkaOutputTopic = topic; }
    public void setPubSubSubscription(String sub) { this.pubSubSubscription = sub; }
    public void setBatchInputPath(String path) { this.batchInputPath = path; }
    public void setSensorEndpoint(String endpoint) { this.sensorEndpoint = endpoint; }
    public void setHdfsUri(String uri) { this.hdfsUri = uri; }
    public void setHdfsBasePath(String path) { this.hdfsBasePath = path; }
    public void setBigQueryDataset(String dataset) { this.bigQueryDataset = dataset; }
}
