package com.pipeline.infrastructure.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.util.Map;

@Configuration
@ConfigurationProperties(prefix = "pipeline")
public class ApplicationConfig {
    
    private String name;
    private String version;
    private String environment;
    
    // Getters and Setters (Spring will auto-populate from application.yml)
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public String getVersion() { return version; }
    public void setVersion(String version) { this.version = version; }
    
    public String getEnvironment() { return environment; }
    public void setEnvironment(String environment) { this.environment = environment; }
}

@Configuration
@ConfigurationProperties(prefix = "kafka")
class KafkaConfig {
    private String bootstrapServers;
    private String inputTopic;
    private String outputTopic;
    private Consumer consumer;
    private Producer producer;
    
    // Getters and Setters
    public String getBootstrapServers() { return bootstrapServers; }
    public void setBootstrapServers(String bootstrapServers) { 
        this.bootstrapServers = bootstrapServers; 
    }
    
    public String getInputTopic() { return inputTopic; }
    public void setInputTopic(String inputTopic) { this.inputTopic = inputTopic; }
    
    public String getOutputTopic() { return outputTopic; }
    public void setOutputTopic(String outputTopic) { this.outputTopic = outputTopic; }
    
    public Consumer getConsumer() { return consumer; }
    public void setConsumer(Consumer consumer) { this.consumer = consumer; }
    
    public Producer getProducer() { return producer; }
    public void setProducer(Producer producer) { this.producer = producer; }
    
    public static class Consumer {
        private String groupId;
        private String autoOffsetReset;
        
        public String getGroupId() { return groupId; }
        public void setGroupId(String groupId) { this.groupId = groupId; }
        
        public String getAutoOffsetReset() { return autoOffsetReset; }
        public void setAutoOffsetReset(String autoOffsetReset) { 
            this.autoOffsetReset = autoOffsetReset; 
        }
    }
    
    public static class Producer {
        private String acks;
        private int retries;
        
        public String getAcks() { return acks; }
        public void setAcks(String acks) { this.acks = acks; }
        
        public int getRetries() { return retries; }
        public void setRetries(int retries) { this.retries = retries; }
    }
}

@Configuration
@ConfigurationProperties(prefix = "spark")
class SparkConfig {
    private String appName;
    private String master;
    private Executor executor;
    
    public String getAppName() { return appName; }
    public void setAppName(String appName) { this.appName = appName; }
    
    public String getMaster() { return master; }
    public void setMaster(String master) { this.master = master; }
    
    public Executor getExecutor() { return executor; }
    public void setExecutor(Executor executor) { this.executor = executor; }
    
    public static class Executor {
        private String memory;
        private int cores;
        
        public String getMemory() { return memory; }
        public void setMemory(String memory) { this.memory = memory; }
        
        public int getCores() { return cores; }
        public void setCores(int cores) { this.cores = cores; }
    }
}