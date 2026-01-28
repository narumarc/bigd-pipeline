package com.pipeline.infrastructure.adapters.ingestion;

import com.google.cloud.pubsub.v1.AckReplyConsumer;
import com.google.cloud.pubsub.v1.MessageReceiver;
import com.google.cloud.pubsub.v1.Subscriber;
import com.google.pubsub.v1.ProjectSubscriptionName;
import com.google.pubsub.v1.PubsubMessage;
import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.models.DataSource;
import com.pipeline.domain.ports.DataIngestionPort;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

public class PubSubIngestionAdapter implements DataIngestionPort {
    private final String projectId;
    private final String subscriptionId;
    private Subscriber subscriber;

    public PubSubIngestionAdapter(String projectId, String subscriptionId) {
        this.projectId = projectId;
        this.subscriptionId = subscriptionId;
    }

    @Override
    public Stream<DataRecord> ingestBatch() {
        throw new UnsupportedOperationException(
            "Pub/Sub is stream-based. Use ingestStream() instead.");
    }

    @Override
    public CompletableFuture<Void> ingestStream(StreamCallback callback) {
        ProjectSubscriptionName subscriptionName = 
            ProjectSubscriptionName.of(projectId, subscriptionId);

        MessageReceiver receiver = (PubsubMessage message, AckReplyConsumer consumer) -> {
            DataRecord record = toDataRecord(message);
            callback.onRecord(record);
            consumer.ack();
        };

        subscriber = Subscriber.newBuilder(subscriptionName, receiver).build();
        subscriber.startAsync().awaitRunning();

        return CompletableFuture.runAsync(() -> {
            try {
                subscriber.awaitTerminated();
            } catch (Exception e) {
                throw new RuntimeException("Pub/Sub streaming failed", e);
            }
        });
    }

    private DataRecord toDataRecord(PubsubMessage message) {
        Map<String, Object> payload = new HashMap<>();
        payload.put("data", message.getData().toStringUtf8());
        payload.put("messageId", message.getMessageId());
        payload.put("attributes", message.getAttributesMap());
        
        return new DataRecord(payload, DataSource.PUBSUB_STREAM);
    }

    @Override
    public void close() {
        if (subscriber != null) {
            subscriber.stopAsync();
        }
    }
}