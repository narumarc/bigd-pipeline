package com.pipeline.infrastructure.adapters.sink;

import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.ports.DataSinkPort;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;

public class KafkaSinkAdapter implements DataSinkPort {
    private final KafkaProducer<String, String> producer;
    private final String topic;

    public KafkaSinkAdapter(Properties kafkaProps, String topic) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, 
                  kafkaProps.getProperty("bootstrap.servers"));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, 
                  StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, 
                  StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        
        this.producer = new KafkaProducer<>(props);
        this.topic = topic;
    }

    @Override
    public CompletableFuture<Void> writeBatch(List<DataRecord> records) {
        List<CompletableFuture<Void>> futures = records.stream()
            .map(this::writeStream)
            .toList();
        
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
    }

    @Override
    public CompletableFuture<Void> writeStream(DataRecord record) {
        return CompletableFuture.runAsync(() -> {
            ProducerRecord<String, String> producerRecord = new ProducerRecord<>(
                topic, 
                record.getId(), 
                recordToJson(record)
            );
            
            producer.send(producerRecord, (metadata, exception) -> {
                if (exception != null) {
                    throw new RuntimeException("Kafka send failed", exception);
                }
            });
        });
    }

    @Override
    public void flush() {
        producer.flush();
    }

    private String recordToJson(DataRecord record) {
        return String.format(
            "{\"id\":\"%s\",\"source\":\"%s\",\"timestamp\":\"%s\",\"data\":%s}",
            record.getId(),
            record.getSource().getType(),
            record.getTimestamp(),
            record.getPayload()
        );
    }
}
