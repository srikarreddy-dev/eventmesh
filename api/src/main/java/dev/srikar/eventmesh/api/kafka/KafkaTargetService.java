package dev.srikar.eventmesh.api.kafka;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;
@Service
public final class KafkaTargetService {
    private final KafkaTargetStore store;
    public KafkaTargetService(KafkaTargetStore store) { this.store = store; }
    public KafkaTarget create(String tenant, String topic, String eventType) {
        if (topic == null || topic.length() > 249 || !topic.matches("[A-Za-z0-9._-]+")
                || topic.equals(".") || topic.equals("..")) throw new IllegalArgumentException("invalid Kafka topic");
        if (eventType == null || eventType.isBlank() || eventType.length() > 128
                || (!eventType.equals("*") && !eventType.matches("[A-Za-z0-9._:-]+"))) {
            throw new IllegalArgumentException("invalid event type");
        }
        return store.create(tenant, topic, eventType).orElseThrow(DuplicateKafkaTargetException::new);
    }
    public List<KafkaTarget> list(String tenant) { return store.list(tenant); }
    public boolean disable(String tenant, UUID id) { return store.disable(tenant, id); }
}
