package com.practice.kafka.consumer;

import com.practice.kafka.event.TicketEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Group "ticket-processor" (from application.properties). Every instance of this app joins the same group,
 * so the 6 partitions are split between instances (step 5).
 */
@Slf4j
@Component
public class TicketConsumer {

    /** Step 7: simulate slow processing. 0 = no delay. Override per instance: --app.consumer.delay-ms=200 */
    @Value("${app.consumer.delay-ms:0}")
    private long delayMs;

    /** Step 8: records with this key fail. Empty = never fail. e.g. --app.consumer.fail-ticket=T-13 */
    @Value("${app.consumer.fail-ticket:}")
    private String failTicket;

    /** Step 8: how many times each matching event fails before succeeding (2 = fail, fail, succeed). */
    @Value("${app.consumer.fail-times:0}")
    private int failTimes;

    /** delivery attempts per eventId, in memory (lost on restart; fine for the experiment) */
    private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();

    @KafkaListener(topics = "${app.kafka.topic}")
    public void consume(ConsumerRecord<String, TicketEvent> record) throws InterruptedException {
        TicketEvent e = record.value();
        if (delayMs > 0) {
            Thread.sleep(delayMs);   // pretend we're calling a slow DB / API
        }

        if (!failTicket.isEmpty() && failTicket.equals(record.key())) {
            int attempt = attempts.computeIfAbsent(e.eventId(), id -> new AtomicInteger()).incrementAndGet();

            // "halfway": the first part of the work has already happened when we fail
            log.info("SIDE EFFECT done (e.g. DB insert / email) partition={} offset={} eventId={} attempt={}",
                    record.partition(), record.offset(), e.eventId(), attempt);

            if (attempt <= failTimes) {
                log.warn("FAILING   partition={} offset={} key={} attempt={} of {} failures",
                        record.partition(), record.offset(), record.key(), attempt, failTimes);
                throw new IllegalStateException("simulated failure for " + record.key() + " attempt " + attempt);
            }
            log.info("SUCCEEDED partition={} offset={} key={} on attempt={}",
                    record.partition(), record.offset(), record.key(), attempt);
        }

        log.info("RECEIVED partition={} offset={} key={} type={} eventId={}",
                record.partition(), record.offset(), record.key(), e.type(), e.eventId());
    }
}
