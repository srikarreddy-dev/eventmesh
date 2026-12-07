package dev.srikar.eventmesh;

@FunctionalInterface
public interface DeliveryHandler {
    DeliveryResult deliver(EventRecord event) throws Exception;
}
