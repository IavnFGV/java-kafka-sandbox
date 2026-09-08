package io.drozda.sandbox.scenario.systemready;

public enum BrokerAvailability {
    AVAILABLE,
    UNAVAILABLE;

    public static BrokerAvailability from(String value) {
        if (value == null || value.isBlank()) {
            return AVAILABLE;
        }
        return valueOf(value.trim().toUpperCase());
    }
}
