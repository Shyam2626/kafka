package com.practice.kafka.producer;

import com.practice.kafka.event.TicketEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * One KafkaTemplate (one KafkaProducer) shared by the whole app: never create a producer per request.
 */
@Slf4j
@Service
public class TicketProducer {

    private final KafkaTemplate<String, TicketEvent> kafkaTemplate;
    private final String topic;

    public TicketProducer(KafkaTemplate<String, TicketEvent> kafkaTemplate,
                          @Value("${app.kafka.topic}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public void send(TicketEvent event) {
        // key = ticketId → partition = hash(key) % 6
        kafkaTemplate.send(topic, event.ticketId(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        // always handle failures: without this, a failed send is silent data loss
                        log.error("SEND FAILED ticket={} type={} : {}", event.ticketId(), event.type(), ex.getMessage());
                        return;
                    }
                    var md = result.getRecordMetadata();
                    log.info("SENT     ticket={} type={} -> partition={} offset={}",
                            event.ticketId(), event.type(), md.partition(), md.offset());
                });
    }
}
