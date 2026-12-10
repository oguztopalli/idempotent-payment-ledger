package com.oguztopalli.paymentledger.config;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
@RequiredArgsConstructor
public class KafkaConfig {

    private final AppProperties appProperties;

    @Bean
    public NewTopic paymentEventsTopic() {
        return TopicBuilder.name(appProperties.getKafka().getTopics().getPaymentEvents())
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic paymentEventsDltTopic() {
        return TopicBuilder.name(appProperties.getKafka().getTopics().getPaymentEventsDlt())
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public CommonErrorHandler kafkaErrorHandler(KafkaOperations<Object, Object> kafkaOperations) {
        String dltTopic = appProperties.getKafka().getTopics().getPaymentEventsDlt();
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaOperations,
                (record, ex) -> new TopicPartition(dltTopic, record.partition())
        );

        FixedBackOff backOff = new FixedBackOff(
                appProperties.getKafka().getDlt().getRetryBackoffMs(),
                appProperties.getKafka().getDlt().getMaxRetries()
        );

        return new DefaultErrorHandler(recoverer, backOff);
    }
}
