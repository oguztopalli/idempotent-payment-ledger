package com.oguztopalli.paymentledger;

import com.oguztopalli.paymentledger.domain.EntryType;
import com.oguztopalli.paymentledger.domain.LedgerEntry;
import com.oguztopalli.paymentledger.domain.LedgerEntryRepository;
import com.oguztopalli.paymentledger.domain.OutboxEvent;
import com.oguztopalli.paymentledger.domain.OutboxEventRepository;
import com.oguztopalli.paymentledger.domain.OutboxStatus;
import com.oguztopalli.paymentledger.dto.AccountResponse;
import com.oguztopalli.paymentledger.dto.CreateAccountRequest;
import com.oguztopalli.paymentledger.dto.CreateTransferRequest;
import com.oguztopalli.paymentledger.dto.TransferResponse;
import com.oguztopalli.paymentledger.messaging.PaymentEventConsumer;
import com.oguztopalli.paymentledger.messaging.PaymentEventDltConsumer;
import com.oguztopalli.paymentledger.service.OutboxRelayService;
import com.oguztopalli.paymentledger.web.TransferController;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@AutoConfigureObservability
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PaymentLedgerIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>(
            DockerImageName.parse("postgres:16-alpine"))
            .withDatabaseName("payment_ledger_test")
            .withUsername("test")
            .withPassword("test");

    @Container
    static final KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("apache/kafka-native:3.8.0"));

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("app.outbox.poll-interval-ms", () -> "500");
        registry.add("app.kafka.dlt.retry-backoff-ms", () -> "100");
        registry.add("app.kafka.dlt.max-retries", () -> "1");
    }

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private LedgerEntryRepository ledgerEntryRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private OutboxRelayService outboxRelayService;

    @Autowired
    private PaymentEventConsumer paymentEventConsumer;

    @Autowired
    private PaymentEventDltConsumer paymentEventDltConsumer;

    @BeforeEach
    void setUp() {
        paymentEventConsumer.clearConsumedEvents();
        paymentEventDltConsumer.clearDeadLetterPayloads();
    }

    @Test
    void endToEndDoubleEntryTransferIdempotentReplayConflictAndKafkaOutboxDelivery() throws Exception {
        AccountResponse alice = createAccount("Alice", "USD", "1000.00");
        AccountResponse bob = createAccount("Bob", "USD", "250.00");

        String idemKey = "tx-e2e-" + UUID.randomUUID();
        CreateTransferRequest transferReq = new CreateTransferRequest(
                alice.id(), bob.id(), new BigDecimal("150.50"), "USD", "Invoice #1042");

        // 1. Initial transfer execution
        ResponseEntity<TransferResponse> first = postTransfer(idemKey, transferReq, TransferResponse.class);
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(first.getHeaders().getFirst(TransferController.IDEMPOTENT_REPLAYED_HEADER)).isEqualTo("false");
        assertThat(first.getBody()).isNotNull();
        UUID transferId = first.getBody().transferId();
        assertThat(first.getBody().ledgerEntries()).hasSize(2);

        // Verify balances and double-entry ledger
        assertThat(getAccount(alice.id()).balance()).isEqualByComparingTo("849.5000");
        assertThat(getAccount(bob.id()).balance()).isEqualByComparingTo("400.5000");

        List<LedgerEntry> entries = ledgerEntryRepository.findByTransferIdOrderByEntryTypeAsc(transferId);
        assertThat(entries).hasSize(2);
        assertThat(entries).extracting(LedgerEntry::getEntryType)
                .containsExactlyInAnyOrder(EntryType.DEBIT, EntryType.CREDIT);

        // 2. Idempotent retry with identical payload -> replayed without double-debiting
        ResponseEntity<TransferResponse> replay = postTransfer(idemKey, transferReq, TransferResponse.class);
        assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(replay.getHeaders().getFirst(TransferController.IDEMPOTENT_REPLAYED_HEADER)).isEqualTo("true");
        assertThat(replay.getBody()).isNotNull();
        assertThat(replay.getBody().transferId()).isEqualTo(transferId);
        assertThat(getAccount(alice.id()).balance()).isEqualByComparingTo("849.5000");
        assertThat(getAccount(bob.id()).balance()).isEqualByComparingTo("400.5000");

        // 3. Same Idempotency-Key with DIFFERENT payload -> 409 Conflict (RFC 7807)
        CreateTransferRequest mutatedReq = new CreateTransferRequest(
                alice.id(), bob.id(), new BigDecimal("999.00"), "USD", "Invoice #1042");
        ResponseEntity<ProblemDetail> conflict = postTransfer(idemKey, mutatedReq, ProblemDetail.class);
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(conflict.getBody()).isNotNull();
        assertThat(conflict.getBody().getTitle()).isEqualTo("Idempotency Key Conflict");

        // 4. Outbox relay publishes to Kafka payment-events and consumer receives it
        outboxRelayService.publishPendingEvents();
        awaitUntil(Duration.ofSeconds(15), () ->
                paymentEventConsumer.getConsumedEvents().stream()
                        .anyMatch(e -> transferId.equals(e.transferId()))
        );

        List<OutboxEvent> outboxEvents = outboxEventRepository.findByAggregateId(transferId);
        assertThat(outboxEvents).hasSize(1);
        assertThat(outboxEvents.get(0).getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(outboxEvents.get(0).getPublishedAt()).isNotNull();
    }

    @Test
    void concurrentRequestsWithSameIdempotencyKeyExecuteExactlyOnce() throws Exception {
        AccountResponse source = createAccount("Concurrent-Source", "USD", "1000.00");
        AccountResponse target = createAccount("Concurrent-Target", "USD", "0.00");

        int threadCount = 10;
        String sharedKey = "storm-" + UUID.randomUUID();
        CreateTransferRequest request = new CreateTransferRequest(
                source.id(), target.id(), new BigDecimal("100.00"), "USD", "retry storm");

        ExecutorService pool = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Callable<ResponseEntity<TransferResponse>>> tasks = new ArrayList<>();

        for (int i = 0; i < threadCount; i++) {
            tasks.add(() -> {
                startGate.await(5, TimeUnit.SECONDS);
                return postTransfer(sharedKey, request, TransferResponse.class);
            });
        }

        List<Future<ResponseEntity<TransferResponse>>> futures = tasks.stream()
                .map(pool::submit)
                .toList();
        startGate.countDown();

        Set<UUID> transferIds = new java.util.HashSet<>();
        long executedCount = 0;
        long replayedCount = 0;

        for (Future<ResponseEntity<TransferResponse>> future : futures) {
            ResponseEntity<TransferResponse> response = future.get(20, TimeUnit.SECONDS);
            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            assertThat(response.getBody()).isNotNull();
            transferIds.add(response.getBody().transferId());
            if ("true".equals(response.getHeaders().getFirst(TransferController.IDEMPOTENT_REPLAYED_HEADER))) {
                replayedCount++;
            } else {
                executedCount++;
            }
        }
        pool.shutdownNow();

        // All 10 concurrent callers receive the EXACT same transferId; exactly 1 executed, 9 replayed
        assertThat(transferIds).hasSize(1);
        assertThat(executedCount).isEqualTo(1);
        assertThat(replayedCount).isEqualTo(threadCount - 1);

        // Balance debited exactly ONCE (no double-spend)
        assertThat(getAccount(source.id()).balance()).isEqualByComparingTo("900.0000");
        assertThat(getAccount(target.id()).balance()).isEqualByComparingTo("100.0000");
        assertThat(ledgerEntryRepository.findByTransferIdOrderByEntryTypeAsc(transferIds.iterator().next())).hasSize(2);
    }

    @Test
    void concurrentBidirectionalTransfersAvoidDeadlocksAndConserveTotalBalance() throws Exception {
        AccountResponse accountA = createAccount("BiDir-A", "USD", "500.00");
        AccountResponse accountB = createAccount("BiDir-B", "USD", "500.00");

        int pairs = 10; // 10 A->B and 10 B->A simultaneously (20 total transfers)
        ExecutorService pool = Executors.newFixedThreadPool(pairs * 2);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Callable<ResponseEntity<TransferResponse>>> tasks = new ArrayList<>();

        for (int i = 0; i < pairs; i++) {
            final int idx = i;
            tasks.add(() -> {
                startGate.await(5, TimeUnit.SECONDS);
                return postTransfer(
                        "bidir-ab-" + idx + "-" + UUID.randomUUID(),
                        new CreateTransferRequest(accountA.id(), accountB.id(), new BigDecimal("10.00"), "USD", "A->B"),
                        TransferResponse.class
                );
            });
            tasks.add(() -> {
                startGate.await(5, TimeUnit.SECONDS);
                return postTransfer(
                        "bidir-ba-" + idx + "-" + UUID.randomUUID(),
                        new CreateTransferRequest(accountB.id(), accountA.id(), new BigDecimal("10.00"), "USD", "B->A"),
                        TransferResponse.class
                );
            });
        }

        List<Future<ResponseEntity<TransferResponse>>> futures = tasks.stream()
                .map(pool::submit)
                .toList();
        startGate.countDown();

        for (Future<ResponseEntity<TransferResponse>> future : futures) {
            ResponseEntity<TransferResponse> res = future.get(30, TimeUnit.SECONDS);
            assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        }
        pool.shutdownNow();

        AccountResponse finalA = getAccount(accountA.id());
        AccountResponse finalB = getAccount(accountB.id());

        // Zero deadlocks, exact balance conservation
        assertThat(finalA.balance()).isEqualByComparingTo("500.0000");
        assertThat(finalB.balance()).isEqualByComparingTo("500.0000");
        assertThat(finalA.balance().add(finalB.balance())).isEqualByComparingTo("1000.0000");
    }

    @Test
    void returnsRfc7807ForInsufficientFundsAndMissingIdempotencyKeyAndRoutesPoisonPillToKafkaDlt() throws Exception {
        AccountResponse sender = createAccount("Sender", "EUR", "50.00");
        AccountResponse receiver = createAccount("Receiver", "EUR", "10.00");

        // 1. Insufficient funds -> 422 Unprocessable Entity (RFC 7807)
        String nsfKey = "nsf-" + UUID.randomUUID();
        ResponseEntity<ProblemDetail> nsfResponse = postTransfer(
                nsfKey,
                new CreateTransferRequest(sender.id(), receiver.id(), new BigDecimal("75.00"), "EUR", "too large"),
                ProblemDetail.class
        );
        assertThat(nsfResponse.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        assertThat(nsfResponse.getBody()).isNotNull();
        assertThat(nsfResponse.getBody().getTitle()).isEqualTo("Insufficient Funds");

        // 2. Missing Idempotency-Key -> 400 Bad Request (RFC 7807)
        HttpHeaders noKeyHeaders = new HttpHeaders();
        noKeyHeaders.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<ProblemDetail> missingHeader = restTemplate.exchange(
                url("/api/transfers"),
                HttpMethod.POST,
                new HttpEntity<>(
                        new CreateTransferRequest(sender.id(), receiver.id(), new BigDecimal("5.00"), "EUR", "no key"),
                        noKeyHeaders),
                ProblemDetail.class
        );
        assertThat(missingHeader.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(missingHeader.getBody()).isNotNull();
        assertThat(missingHeader.getBody().getTitle()).isEqualTo("Missing Required Header");

        // 3. Poison-pill consumer failure routes message to Dead Letter Topic (payment-events.dlt)
        String dltKey = "dlt-" + UUID.randomUUID();
        ResponseEntity<TransferResponse> poisonTransfer = postTransfer(
                dltKey,
                new CreateTransferRequest(
                        sender.id(), receiver.id(), new BigDecimal("10.00"), "EUR",
                        "Trigger " + PaymentEventConsumer.SIMULATED_FAILURE_TOKEN),
                TransferResponse.class
        );
        assertThat(poisonTransfer.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID poisonTransferId = poisonTransfer.getBody().transferId();

        outboxRelayService.publishPendingEvents();
        awaitUntil(Duration.ofSeconds(15), () ->
                paymentEventDltConsumer.getDeadLetterPayloads().stream()
                        .anyMatch(payload -> payload.contains(poisonTransferId.toString()))
        );

        // 4. Actuator Prometheus metrics endpoint exposes custom ledger metrics
        ResponseEntity<String> prometheus = restTemplate.getForEntity(url("/actuator/prometheus"), String.class);
        assertThat(prometheus.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(prometheus.getBody())
                .contains("ledger_transfers_total")
                .contains("ledger_outbox_events_total")
                .contains("ledger_kafka_dlt_events_total");
    }

    private AccountResponse createAccount(String owner, String currency, String balance) {
        ResponseEntity<AccountResponse> response = restTemplate.postForEntity(
                url("/api/accounts"),
                new CreateAccountRequest(owner, currency, new BigDecimal(balance)),
                AccountResponse.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        return response.getBody();
    }

    private AccountResponse getAccount(UUID accountId) {
        ResponseEntity<AccountResponse> response = restTemplate.getForEntity(
                url("/api/accounts/" + accountId), AccountResponse.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        return response.getBody();
    }

    private <T> ResponseEntity<T> postTransfer(String idempotencyKey, CreateTransferRequest body, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(TransferController.IDEMPOTENCY_KEY_HEADER, idempotencyKey);
        return restTemplate.exchange(
                url("/api/transfers"),
                HttpMethod.POST,
                new HttpEntity<>(body, headers),
                responseType
        );
    }

    private void awaitUntil(Duration timeout, java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(150);
        }
        assertThat(condition.getAsBoolean())
                .as("Condition not satisfied within %s (consumed=%s, dlt=%s)",
                        timeout,
                        paymentEventConsumer.getConsumedEvents().stream()
                                .map(e -> e.transferId().toString()).collect(Collectors.joining(",")),
                        paymentEventDltConsumer.getDeadLetterPayloads().size())
                .isTrue();
    }

    private String url(String path) {
        return "http://localhost:" + port + path;
    }
}
