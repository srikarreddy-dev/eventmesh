package dev.srikar.eventmesh.api.kafka;
import java.util.Map;
public interface KafkaTransport {
    void publish(String topic, String key, String body, Map<String,String> headers) throws Exception;
}
