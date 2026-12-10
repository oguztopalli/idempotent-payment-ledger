package com.oguztopalli.paymentledger.messaging;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@Slf4j
@Component
public class PaymentEventDltConsumer {

    private static final int MAX_RETAINED_RECORDS = 100;

    private final Counter dltCounter;
    private final CopyOnWriteArrayList<String> deadLetterPayloads = new CopyOnWriteArrayList<>();

    public PaymentEventDltConsumer(MeterRegistry meterRegistry) {
        this.dltCounter = Counter.builder("ledger.kafka.dlt.events.total")
                .description("Total payment events routed to the Dead Letter Topic")
                .register(meterRegistry);
    }

    @KafkaListener(
            topics = "${app.kafka.topics.payment-events-dlt:payment-events.dlt}",
            groupId = "${spring.kafka.consumer.group-id:payment-ledger-consumers}-dlt"
    )
    public void onDeadLetterEvent(ConsumerRecord<String, String> record) {
        if (deadLetterPayloads.size() >= MAX_RETAINED_RECORDS) {
            deadLetterPayloads.remove(0);
        }
        deadLetterPayloads.add(record.value());
        dltCounter.increment();

        log.error("Received Dead Letter Topic record: topic={} partition={} offset={} key={} payload={}",
                record.topic(), record.partition(), record.offset(), record.key(), record.value());
    }

    public List<String> getDeadLetterPayloads() {
        return List.copyOf(deadLetterPayloads);
    }

    public void clearDeadLetterPayloads() {
        deadLetterPayloads.clear();
    }
}
