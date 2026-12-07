package dev.srikar.eventmesh;

public record DeliveryResult(boolean successful, boolean retryable, String message) {
    public static DeliveryResult success() {
        return new DeliveryResult(true, false, "delivered");
    }

    public static DeliveryResult retryableFailure(String message) {
        return new DeliveryResult(false, true, message);
    }

    public static DeliveryResult permanentFailure(String message) {
        return new DeliveryResult(false, false, message);
    }
}
