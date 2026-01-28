package com.pipeline.infrastructure.adapters.ingestion;

import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.models.DataSource;
import com.pipeline.domain.ports.DataIngestionPort;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

public class SensorStreamAdapter implements DataIngestionPort {
    private final String endpoint;
    private final AtomicBoolean running = new AtomicBoolean(false);

    public SensorStreamAdapter(String endpoint) {
        this.endpoint = endpoint;
    }

    @Override
    public Stream<DataRecord> ingestBatch() {
        throw new UnsupportedOperationException(
            "Sensor data is stream-based. Use ingestStream() instead.");
    }

    @Override
    public CompletableFuture<Void> ingestStream(StreamCallback callback) {
        return CompletableFuture.runAsync(() -> {
            running.set(true);
            
            while (running.get()) {
                try {
                    DataRecord record = fetchSensorData();
                    callback.onRecord(record);
                    Thread.sleep(100); // Polling interval
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    System.err.println("Error fetching sensor data: " + e.getMessage());
                }
            }
        });
    }

    private DataRecord fetchSensorData() throws Exception {
        URL url = new URL(endpoint);
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("GET");
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(5000);

        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(conn.getInputStream()))) {
            String response = reader.readLine();
            
            Map<String, Object> payload = new HashMap<>();
            payload.put("sensor_data", response);
            payload.put("timestamp", System.currentTimeMillis());
            payload.put("endpoint", endpoint);
            
            return new DataRecord(payload, DataSource.SENSOR_IOT);
        } finally {
            conn.disconnect();
        }
    }

    @Override
    public void close() {
        running.set(false);
    }
}