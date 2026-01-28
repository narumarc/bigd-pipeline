package com.pipeline.infrastructure.adapters.ingestion;

import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.models.DataSource;
import com.pipeline.domain.ports.DataIngestionPort;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

public class KafkaIngestionAdapter implements DataIngestionPort {
    private final KafkaConsumer<String, String> consumer;
    private final String topic;
    private final AtomicBoolean running = new AtomicBoolean(false);

    public KafkaIngestionAdapter(Properties kafkaProps, String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, 
                  kafkaProps.getProperty("bootstrap.servers"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, 
                  kafkaProps.getProperty("group.id"));
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, 
                  StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, 
                  StringDeserializer.class.getName());
        
        this.consumer = new KafkaConsumer<>(props);
        this.topic = topic;
        this.consumer.subscribe(Collections.singletonList(topic));
    }

    @Override
    public Stream<DataRecord> ingestBatch() {
        var records = consumer.poll(Duration.ofSeconds(5));
        return StreamSupport.stream(records.spliterator(), false)
            .map(this::toDataRecord);
    }

    @Override
    public CompletableFuture<Void> ingestStream(StreamCallback callback) {
        return CompletableFuture.runAsync(() -> {
            running.set(true);
            while (running.get()) {
                var records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    callback.onRecord(toDataRecord(record));
                }
            }
        });
    }

    private DataRecord toDataRecord(ConsumerRecord<String, String> record) {
        Map<String, Object> payload = new HashMap<>();
        payload.put("key", record.key());
        payload.put("value", record.value());
        payload.put("partition", record.partition());
        payload.put("offset", record.offset());
        
        return new DataRecord(payload, DataSource.KAFKA_STREAM);
    }

    @Override
    public void close() {
        running.set(false);
        consumer.close();
    }
}
