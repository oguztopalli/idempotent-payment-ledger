package com.oguztopalli.paymentledger.service;

import com.oguztopalli.paymentledger.config.AppProperties;
import com.oguztopalli.paymentledger.domain.OutboxEvent;
import com.oguztopalli.paymentledger.domain.OutboxEventRepository;
import com.oguztopalli.paymentledger.domain.OutboxStatus;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Polls pending rows from {@code outbox_events} using {@code FOR UPDATE SKIP LOCKED}
 * and publishes them reliably to Apache Kafka.
 */
@Slf4j
@Service
public class OutboxRelayService {

    private static final long KAFKA_SEND_TIMEOUT_SECONDS = 5L;

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionTemplate transactionTemplate;
    private final AppProperties appProperties;
    private final Counter publishedCounter;
    private final Counter failedCounter;

    public OutboxRelayService(
            OutboxEventRepository outboxEventRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            TransactionTemplate transactionTemplate,
            AppProperties appProperties,
            MeterRegistry meterRegistry
    ) {
        this.outboxEventRepository = outboxEventRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.transactionTemplate = transactionTemplate;
        this.appProperties = appProperties;

        String outboxDesc = "Transactional outbox event relay outcomes";
        this.publishedCounter = Counter.builder("ledger.outbox.events.total")
                .tag("result", "published")
                .description(outboxDesc)
                .register(meterRegistry);
        this.failedCounter = Counter.builder("ledger.outbox.events.total")
                .tag("result", "failed")
                .description(outboxDesc)
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-interval-ms:1000}")
    public void scheduledRelay() {
        if (!appProperties.getOutbox().isEnabled()) {
            return;
        }
        publishPendingEvents();
    }

    public int publishPendingEvents() {
        Integer publishedCount = transactionTemplate.execute(status -> {
            int batchSize = appProperties.getOutbox().getBatchSize();
            List<OutboxEvent> batch = outboxEventRepository.claimPendingBatch(batchSize);
            if (batch.isEmpty()) {
                return 0;
            }

            int published = 0;
            int maxAttempts = appProperties.getOutbox().getMaxAttempts();

            for (OutboxEvent event : batch) {
                try {
                    ProducerRecord<String, String> record = new ProducerRecord<>(
                            event.getTopic(),
                            event.getPartitionKey(),
                            event.getPayload()
                    );
                    record.headers().add("event-id", event.getId().toString().getBytes(StandardCharsets.UTF_8));
                    record.headers().add("event-type", event.getEventType().getBytes(StandardCharsets.UTF_8));
                    record.headers().add("aggregate-id", event.getAggregateId().toString().getBytes(StandardCharsets.UTF_8));

                    kafkaTemplate.send(record).get(KAFKA_SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);

                    event.setStatus(OutboxStatus.PUBLISHED);
                    event.setPublishedAt(Instant.now());
                    event.setAttempts(event.getAttempts() + 1);
                    event.setLastError(null);
                    published++;
                    publishedCounter.increment();
                } catch (Exception ex) {
                    int nextAttempts = event.getAttempts() + 1;
                    event.setAttempts(nextAttempts);
                    event.setLastError(truncateError(ex.getMessage()));
                    if (nextAttempts >= maxAttempts) {
                        event.setStatus(OutboxStatus.FAILED);
                        failedCounter.increment();
                    }
                    log.warn("Failed to relay outbox event {} (attempt {}/{}): {}",
                            event.getId(), nextAttempts, maxAttempts, ex.getMessage());
                }
            }

            outboxEventRepository.saveAll(batch);
            return published;
        });

        return publishedCount != null ? publishedCount : 0;
    }

    private String truncateError(String error) {
        if (error == null) {
            return "Unknown Kafka publish error";
        }
        return error.length() > 500 ? error.substring(0, 500) : error;
    }
}
