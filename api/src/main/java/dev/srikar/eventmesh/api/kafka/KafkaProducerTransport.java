package dev.srikar.eventmesh.api.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="eventmesh.kafka.enabled", havingValue="true")
public final class KafkaProducerTransport implements KafkaTransport, AutoCloseable {
    private final KafkaProducer<String,String> producer;
    public KafkaProducerTransport(Environment environment) {
        String bootstrap = environment.getProperty("spring.kafka.bootstrap-servers", "");
        if (bootstrap.isBlank()) throw new IllegalArgumentException("Kafka bootstrap servers are required");
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        properties.put(ProducerConfig.RETRIES_CONFIG, "10");
        properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "10000");
        properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "5000");
        properties.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        String protocol = environment.getProperty("eventmesh.kafka.security-protocol");
        if (protocol != null && !protocol.isBlank()) properties.put("security.protocol", protocol);
        String mechanism = environment.getProperty("eventmesh.kafka.sasl-mechanism");
        if (mechanism != null && !mechanism.isBlank()) properties.put("sasl.mechanism", mechanism);
        String jaas = environment.getProperty("eventmesh.kafka.sasl-jaas-config");
        if (jaas != null && !jaas.isBlank()) properties.put("sasl.jaas.config", jaas);
        producer = new KafkaProducer<>(properties);
    }
    @Override public void publish(String topic, String key, String body, Map<String,String> headers) throws Exception {
        ProducerRecord<String,String> record = new ProducerRecord<>(topic, key, body);
        headers.forEach((name, value) -> record.headers().add(
                new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8))));
        producer.send(record).get(12, TimeUnit.SECONDS);
    }
    @Override public void close() { producer.close(Duration.ofSeconds(5)); }
}
