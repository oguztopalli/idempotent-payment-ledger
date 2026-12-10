package com.oguztopalli.paymentledger.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Getter
@Setter
@ConfigurationProperties(prefix = "app")
public class AppProperties {

    private Idempotency idempotency = new Idempotency();
    private Outbox outbox = new Outbox();
    private Kafka kafka = new Kafka();

    @Getter
    @Setter
    public static class Idempotency {
        private long ttlHours = 24;
    }

    @Getter
    @Setter
    public static class Outbox {
        private boolean enabled = true;
        private long pollIntervalMs = 1000;
        private int batchSize = 50;
        private int maxAttempts = 5;
    }

    @Getter
    @Setter
    public static class Kafka {
        private Topics topics = new Topics();
        private Dlt dlt = new Dlt();

        @Getter
        @Setter
        public static class Topics {
            private String paymentEvents = "payment-events";
            private String paymentEventsDlt = "payment-events.dlt";
        }

        @Getter
        @Setter
        public static class Dlt {
            private long retryBackoffMs = 500;
            private long maxRetries = 2;
        }
    }
}
