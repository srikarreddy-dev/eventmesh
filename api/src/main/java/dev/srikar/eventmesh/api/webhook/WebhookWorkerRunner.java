package dev.srikar.eventmesh.api.webhook;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="eventmesh.webhook-worker.enabled", havingValue="true")
public final class WebhookWorkerRunner implements ApplicationRunner {
    private final WebhookDeliveryWorker worker;

    public WebhookWorkerRunner(WebhookDeliveryWorker worker) { this.worker = worker; }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        String owner = System.getenv().getOrDefault("HOSTNAME", "eventmesh-webhook-worker");
        while (!Thread.currentThread().isInterrupted()) {
            var result = worker.dispatchDue(owner, 50);
            if (result.attempted() == 0) Thread.sleep(500);
        }
    }
}
