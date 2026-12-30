package com.practice.kafka.web;

import com.practice.kafka.event.TicketEvent;
import com.practice.kafka.producer.TicketProducer;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * curl -X POST localhost:8080/tickets/42/CREATED
 * curl -X POST localhost:8080/tickets/bulk/1000      (step 7: many events at once)
 */
@RestController
@RequestMapping("/tickets")
public class TicketController {

    private final TicketProducer producer;

    public TicketController(TicketProducer producer) {
        this.producer = producer;
    }

    @PostMapping("/{ticketId}/{type}")
    public TicketEvent send(@PathVariable String ticketId, @PathVariable TicketEvent.Type type) {
        TicketEvent event = TicketEvent.of(ticketId, type);
        producer.send(event);
        return event;
    }

    /** Sends {count} CREATED events spread over 50 ticket ids (T-0 .. T-49), so all partitions get data. */
    @PostMapping("/bulk/{count}")
    public Map<String, Object> bulk(@PathVariable int count) {
        for (int i = 0; i < count; i++) {
            producer.send(TicketEvent.of("T-" + (i % 50), TicketEvent.Type.CREATED));
        }
        return Map.of("sent", count);
    }
}
