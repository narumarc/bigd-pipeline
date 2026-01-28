package com.pipeline.integration;

import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.models.DataSource;
import com.pipeline.infrastructure.adapters.transformation.SparkTransformationAdapter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration test for Spark transformation
 * Disabled on Java 17+ due to module system issues
 */
@DisabledIfSystemProperty(named = "java.version", matches = "17.*", 
    disabledReason = "Spark has compatibility issues with Java 17 module system")
class SparkIntegrationTest {
    
    private SparkTransformationAdapter adapter;

    @BeforeEach
    void setUp() {
        // Set Spark properties for testing
        System.setProperty("spark.master", "local[1]");
        System.setProperty("spark.driver.host", "localhost");
        
        adapter = new SparkTransformationAdapter("test-app");
    }

    @AfterEach
    void tearDown() {
        if (adapter != null) {
            adapter.close();
        }
    }

    @Test
    void testTransformBatch() {
        // Arrange
        Map<String, Object> payload = new HashMap<>();
        payload.put("value", 100);
        payload.put("type", "sensor");
        
        DataRecord record = new DataRecord(payload, DataSource.SENSOR_IOT);
        List<DataRecord> records = List.of(record);

        // Act
        List<DataRecord> transformed = adapter.transformBatch(records);

        // Assert
        assertEquals(1, transformed.size());
        DataRecord result = transformed.get(0);
        assertTrue(result.getPayload().containsKey("processed_by"));
        assertEquals("spark", result.getPayload().get("processed_by"));
        assertEquals(DataRecord.RecordStatus.ENRICHED, result.getStatus());
    }

    @Test
    void testTransformAsync() {
        // Arrange
        Map<String, Object> payload = new HashMap<>();
        payload.put("async", "test");
        DataRecord record = new DataRecord(payload, DataSource.KAFKA_STREAM);

        // Act
        DataRecord result = adapter.transformAsync(record).join();

        // Assert
        assertNotNull(result);
        assertTrue(result.getPayload().containsKey("enriched_at"));
    }
}