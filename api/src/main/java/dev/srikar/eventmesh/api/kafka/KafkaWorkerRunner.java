package dev.srikar.eventmesh.api.kafka;

import java.util.UUID;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="eventmesh.kafka.enabled", havingValue="true")
public final class KafkaWorkerRunner implements ApplicationRunner {
    private final KafkaDeliveryWorker worker;
    public KafkaWorkerRunner(KafkaDeliveryWorker worker) { this.worker = worker; }
    @Override public void run(ApplicationArguments args) throws Exception {
        String host=System.getenv().getOrDefault("HOSTNAME","eventmesh-kafka-worker");
        if(host.length()>90) host=host.substring(0,90);
        String owner=host+"-"+UUID.randomUUID();
        while(!Thread.currentThread().isInterrupted()) {
            var result=worker.dispatchDue(owner,100);
            if(result.attempted()==0) Thread.sleep(500);
        }
    }
}
