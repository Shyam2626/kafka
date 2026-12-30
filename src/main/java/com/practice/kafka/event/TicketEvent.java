package com.practice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/**
 * The event sent to Kafka. Key = ticketId (so all events of one ticket go to one partition, in order).
 * eventId is unique per event; we will use it for the idempotent consumer in step 9.
 */
public record TicketEvent(String eventId, String ticketId, Type type, Instant timestamp) {

    public enum Type { CREATED, ASSIGNED, CLOSED }

    public static TicketEvent of(String ticketId, Type type) {
        return new TicketEvent(UUID.randomUUID().toString(), ticketId, type, Instant.now());
    }
}
