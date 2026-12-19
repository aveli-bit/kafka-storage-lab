package lab;

import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

final class EventProducer implements AutoCloseable {
    private final KafkaProducer<String, String> producer;

    EventProducer(String bootstrap) {
        var config = new Properties();
        config.put("bootstrap.servers", bootstrap);
        config.put("acks", "all");
        config.put("compression.type", "none");
        config.put("linger.ms", 5);
        config.put("batch.size", 32768);
        config.put("key.serializer", StringSerializer.class.getName());
        config.put("value.serializer", StringSerializer.class.getName());
        producer = new KafkaProducer<>(config);
    }

    RecordMetadata send(String topic, String key, String value) throws Exception {
        return sendAt(topic, key, value, null);
    }

    RecordMetadata sendAt(String topic, String key, String value, Long timestamp) throws Exception {
        return producer.send(new ProducerRecord<>(topic, 0, timestamp, key, value)).get(15, TimeUnit.SECONDS);
    }

    void burst(String topic, String keyPrefix, int first, int count, int valueBytes) throws Exception {
        String value = "x".repeat(valueBytes);
        var pending = new java.util.ArrayList<java.util.concurrent.Future<RecordMetadata>>(count);
        for (int i = first; i < first + count; i++) {
            pending.add(producer.send(new ProducerRecord<>(topic, 0, keyPrefix + String.format("%06d", i), value)));
        }
        producer.flush();
        for (var result : pending) {
            result.get(15, TimeUnit.SECONDS);
        }
    }

    @Override
    public void close() {
        producer.close(java.time.Duration.ofSeconds(5));
    }
}

