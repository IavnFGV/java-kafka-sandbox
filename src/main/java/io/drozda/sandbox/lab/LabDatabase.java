package io.drozda.sandbox.lab;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** The external system next to Kafka. It is not part of Kafka's transactions, which is the point. */
final class LabDatabase {

    record Row(String service, String eventId, String key, String type, int amount) {
    }

    record OutboxRow(LabEvent event, boolean sent) {
    }

    private final List<Row> rows = new ArrayList<>();
    private final Set<String> processedIds = new HashSet<>();
    private final List<OutboxRow> outbox = new ArrayList<>();
    private boolean available = true;

    synchronized boolean available() {
        return available;
    }

    synchronized void available(boolean value) {
        available = value;
    }

    /** @return false when a unique constraint on (service, event id) rejected a duplicate. */
    synchronized boolean apply(String service, LabEvent event, boolean unique) {
        requireAvailable();
        if (unique && !processedIds.add(service + "|" + event.id())) return false;
        rows.add(new Row(service, event.id(), event.key(), event.type(), event.amount()));
        return true;
    }

    synchronized void saveOrder(LabEvent event, boolean withOutbox) {
        requireAvailable();
        rows.add(new Row("orders", event.id(), event.key(), event.type(), event.amount()));
        if (withOutbox) outbox.add(new OutboxRow(event, false));
    }

    synchronized List<LabEvent> unsent() {
        return outbox.stream().filter(row -> !row.sent()).map(OutboxRow::event).toList();
    }

    synchronized void markSent(String eventId) {
        outbox.replaceAll(row -> row.event().id().equals(eventId) ? new OutboxRow(row.event(), true) : row);
    }

    synchronized List<Row> rows() {
        return List.copyOf(rows);
    }

    synchronized List<OutboxRow> outbox() {
        return List.copyOf(outbox);
    }

    private void requireAvailable() {
        if (!available) throw new TemporaryFailure("база данных недоступна");
    }

    static final class TemporaryFailure extends RuntimeException {
        TemporaryFailure(String message) {
            super(message);
        }
    }
}
