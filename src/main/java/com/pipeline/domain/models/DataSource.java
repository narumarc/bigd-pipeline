package com.pipeline.domain.models;

public enum DataSource {
    KAFKA_STREAM("kafka"),
    PUBSUB_STREAM("pubsub"),
    BATCH_FILE("batch"),
    SENSOR_IOT("sensor"),
    API_ENDPOINT("api");

    private final String type;

    DataSource(String type) {
        this.type = type;
    }

    public String getType() {
        return type;
    }
}