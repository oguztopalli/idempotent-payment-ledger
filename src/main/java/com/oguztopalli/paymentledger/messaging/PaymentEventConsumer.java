package com.oguztopalli.paymentledger.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.oguztopalli.paymentledger.dto.TransferCompletedEvent;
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
public class PaymentEventConsumer {

    public static final String SIMULATED_FAILURE_TOKEN = "FAIL_CONSUMER";
    private static final int MAX_RETAINED_EVENTS = 100;

    private final ObjectMapper objectMapper;
    private final Counter consumedCounter;
    private final Counter processingErrorCounter;
    private final CopyOnWriteArrayList<TransferCompletedEvent> consumedEvents = new CopyOnWriteArrayList<>();

    public PaymentEventConsumer(ObjectMapper objectMapper, MeterRegistry meterRegistry) {
        this.objectMapper = objectMapper;
        String desc = "Kafka payment-events consumer outcomes";
        this.consumedCounter = Counter.builder("ledger.kafka.consumer.events.total")
                .tag("result", "consumed")
                .description(desc)
                .register(meterRegistry);
        this.processingErrorCounter = Counter.builder("ledger.kafka.consumer.events.total")
                .tag("result", "error")
                .description(desc)
                .register(meterRegistry);
    }

    @KafkaListener(
            topics = "${app.kafka.topics.payment-events:payment-events}",
            groupId = "${spring.kafka.consumer.group-id:payment-ledger-consumers}"
    )
    public void onPaymentEvent(ConsumerRecord<String, String> record) {
        try {
            TransferCompletedEvent event = objectMapper.readValue(record.value(), TransferCompletedEvent.class);
            if (event.description() != null && event.description().contains(SIMULATED_FAILURE_TOKEN)) {
                throw new IllegalStateException(
                        "Simulated downstream consumer failure for transferId=" + event.transferId());
            }

            if (consumedEvents.size() >= MAX_RETAINED_EVENTS) {
                consumedEvents.remove(0);
            }
            consumedEvents.add(event);
            consumedCounter.increment();

            log.info("Consumed payment event: eventId={} transferId={} amount={} {} from={} to={}",
                    event.eventId(), event.transferId(), event.amount(), event.currency(),
                    event.fromAccountId(), event.toAccountId());
        } catch (Exception ex) {
            processingErrorCounter.increment();
            log.warn("Payment event processing failed for key={} offset={}: {}",
                    record.key(), record.offset(), ex.getMessage());
            throw new IllegalStateException("Failed to process payment event", ex);
        }
    }

    public List<TransferCompletedEvent> getConsumedEvents() {
        return List.copyOf(consumedEvents);
    }

    public void clearConsumedEvents() {
        consumedEvents.clear();
    }
}
