package com.pipeline.integration;

import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.models.DataSource;
import com.pipeline.infrastructure.adapters.ingestion.KafkaIngestionAdapter;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration test for Kafka - Only runs if Docker is available
 */
@EnabledIfEnvironmentVariable(named = "DOCKER_AVAILABLE", matches = "true", 
    disabledReason = "Docker not available - skipping Kafka integration tests")
class KafkaIntegrationTest {
    
    private KafkaContainer kafka;
    private KafkaIngestionAdapter adapter;
    private String topic = "test-topic";

    @BeforeEach
    void setUp() {
        try {
            kafka = new KafkaContainer(
                DockerImageName.parse("confluentinc/cp-kafka:7.5.0")
            );
            kafka.start();
            
            Properties props = new Properties();
            props.setProperty("bootstrap.servers", kafka.getBootstrapServers());
            props.setProperty("group.id", "test-group");
            
            adapter = new KafkaIngestionAdapter(props, topic);
            
            // Produce test messages
            produceTestMessages();
            
        } catch (Exception e) {
            throw new RuntimeException("Failed to set up Kafka test environment", e);
        }
    }

    @AfterEach
    void tearDown() {
        if (adapter != null) {
            adapter.close();
        }
        if (kafka != null) {
            kafka.stop();
        }
    }

    @Test
    void testIngestBatch() {
        // Act
        Stream<DataRecord> records = adapter.ingestBatch();

        // Assert
        AtomicInteger count = new AtomicInteger();
        records.forEach(record -> {
            assertNotNull(record);
            assertEquals(DataSource.KAFKA_STREAM, record.getSource());
            count.incrementAndGet();
        });
        
        assertTrue(count.get() > 0);
    }

    private void produceTestMessages() {
        Properties props = new Properties();
        props.put("bootstrap.servers", kafka.getBootstrapServers());
        props.put("key.serializer", 
            "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", 
            "org.apache.kafka.common.serialization.StringSerializer");
        
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < 10; i++) {
                ProducerRecord<String, String> record = new ProducerRecord<>(
                    topic, 
                    "key-" + i, 
                    "{\"test\":\"message-" + i + "\"}"
                );
                producer.send(record);
            }
            producer.flush();
        }
    }
}
