package com.aegispay.services.payment.adapters.out.mongo;

import com.aegispay.contract.events.v1.PaymentEventType;
import com.aegispay.contract.events.v1.PaymentEventV1;
import com.aegispay.sdk.apicompat.IdempotencyStore;
import com.aegispay.sdk.context.ContextHeaders;
import com.aegispay.sdk.context.RequestContextHolder;
import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.messaging.AvroBinaryCodec;
import com.aegispay.sdk.messaging.OutboxStore;
import com.aegispay.sdk.messaging.OutboxStore.OutboxMessage;
import com.aegispay.sdk.persistence.mongo.MoneyCodec;
import com.aegispay.sdk.persistence.mongo.MongoMigrationRunner.MigrationStep;
import com.aegispay.sdk.persistence.mongo.MongoRetryExecutor;
import com.aegispay.sdk.persistence.mongo.TenantScopedCollection;
import com.aegispay.sdk.persistence.mongo.TenantScopedDatabase;
import com.aegispay.services.payment.application.PaymentPorts.OutboxRelayPort;
import com.aegispay.services.payment.application.PaymentPorts.PaymentDomainEvent;
import com.aegispay.services.payment.application.PaymentPorts.PaymentIdempotencyPort;
import com.aegispay.services.payment.application.PaymentPorts.PaymentStore;
import com.aegispay.services.payment.domain.Payment;
import com.aegispay.services.payment.domain.PaymentState;
import com.mongodb.ErrorCategory;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoWriteException;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.Updates;
import com.mongodb.client.model.ValidationLevel;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.bson.Document;
import org.bson.codecs.configuration.CodecRegistries;
import org.bson.codecs.configuration.CodecRegistry;
import org.eclipse.microprofile.config.inject.ConfigProperty;

@ApplicationScoped
public class PaymentMongoAdapter implements PaymentStore, PaymentIdempotencyPort, OutboxRelayPort {
    private static final String PAYMENTS_COLLECTION = "payments";
    private static final String IDEMPOTENCY_COLLECTION = "idempotency_keys";
    private static final String OUTBOX_COLLECTION = "outbox_events";
    private static final String LOCKS_COLLECTION = "distributed_locks";
    private static final String PAYMENT_TOPIC = "aegis.payment.events.v1";

    private static final ScopedValue<ClientSession> ACTIVE_SESSION = ScopedValue.newInstance();
    private static final TransactionOptions TX_OPTIONS = TransactionOptions.builder()
            .readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY)
            .build();

    private final MongoClient mongoClient;
    private final String databaseName;
    private final boolean autoMigrate;
    private final MongoRetryExecutor retryExecutor = new MongoRetryExecutor(3, Duration.ofMillis(25));
    private final CodecRegistry codecRegistry = CodecRegistries.fromRegistries(
            CodecRegistries.fromCodecs(new MoneyCodec()),
            MongoClientSettings.getDefaultCodecRegistry());

    @Inject
    public PaymentMongoAdapter(
            MongoClient mongoClient,
            @ConfigProperty(name = "quarkus.mongodb.database", defaultValue = "payments_db") String databaseName,
            @ConfigProperty(name = "aegis.mongodb.auto-migrate", defaultValue = "true") boolean autoMigrate) {
        this.mongoClient = mongoClient;
        this.databaseName = databaseName;
        this.autoMigrate = autoMigrate;
    }

    void onStart(@Observes StartupEvent event) {
        if (autoMigrate) {
            runMigrations();
        }
    }

    public void runMigrations() {
        scopedDb().migrationRunner(LOCKS_COLLECTION, Clock.systemUTC()).applyPending(
                "payment-" + UUID.randomUUID(),
                List.of(new MigrationStep(1, "init-payments-idempotency-outbox", this::migrateV1)));
    }

    @Override
    public <T> T inTransaction(Supplier<T> work) {
        try {
            return retryExecutor.execute(() -> {
                try (ClientSession session = mongoClient.startSession()) {
                    return ScopedValue.where(ACTIVE_SESSION, session)
                            .call(() -> session.withTransaction(work::get, TX_OPTIONS));
                }
            });
        } catch (RuntimeException runtimeException) {
            throw runtimeException;
        } catch (Exception transactionException) {
            throw new IllegalStateException("MongoDB transaction failed", transactionException);
        }
    }

    @Override
    public void save(Payment payment) {
        Document paymentDocument = toDocument(payment);
        TenantScopedCollection<Document> paymentsCollection = scopedDb().collection(PAYMENTS_COLLECTION);
        ReplaceOptions upsertOptions = new ReplaceOptions().upsert(true);
        if (ACTIVE_SESSION.isBound()) {
            paymentsCollection.replaceOne(ACTIVE_SESSION.get(), Filters.eq("_id", payment.paymentId()), paymentDocument, upsertOptions);
        } else {
            try (ClientSession session = mongoClient.startSession()) {
                paymentsCollection.replaceOne(session, Filters.eq("_id", payment.paymentId()), paymentDocument, upsertOptions);
            }
        }
    }

    @Override
    public Optional<Payment> findById(TenantId tenantId, String paymentId) {
        Document paymentDocument = scopedDb().collection(PAYMENTS_COLLECTION)
                .find(Filters.eq("_id", paymentId))
                .first();
        return paymentDocument == null ? Optional.empty() : Optional.of(fromDocument(paymentDocument));
    }

    @Override
    public void enqueueOutbox(PaymentDomainEvent event) {
        if (!ACTIVE_SESSION.isBound()) {
            throw new IllegalStateException("Outbox write requires active MongoDB ClientSession");
        }
        byte[] avroPayload = serializeAvro(event);
        String correlationId = RequestContextHolder.current().correlationId();
        Map<String, String> headers = Map.of(
                ContextHeaders.TENANT_ID_INTERNAL, event.tenantId(),
                ContextHeaders.CORRELATION_ID, correlationId);
        OutboxMessage outboxMessage = new OutboxMessage(
                event.eventId(),
                event.tenantId(),
                PAYMENT_TOPIC,
                event.tenantId() + ":" + event.paymentId(),
                event.type().name(),
                1,
                avroPayload,
                headers);
        outboxStore().enqueue(ACTIVE_SESSION.get(), outboxMessage);
    }

    @Override
    public AcquireResult tryAcquire(TenantId tenantId, String idempotencyKey, String requestHash, Duration ttl) {
        TenantScopedCollection<Document> idempotencyCollection = scopedDb().collection(IDEMPOTENCY_COLLECTION);
        Instant now = Instant.now();
        Document marker = new Document("_id", tenantId.value() + ":" + idempotencyKey)
                .append("tenantId", tenantId.value())
                .append("idempotencyKey", idempotencyKey)
                .append("requestHash", requestHash)
                .append("status", "IN_FLIGHT")
                .append("expiresAt", Date.from(now.plus(ttl)))
                .append("createdAt", Date.from(now));
        try {
            idempotencyCollection.insertOne(marker);
            return new AcquireResult.Acquired();
        } catch (MongoWriteException writeException) {
            if (writeException.getError().getCategory() != ErrorCategory.DUPLICATE_KEY) {
                throw writeException;
            }
            Document existingRecord = idempotencyCollection.find(Filters.eq("idempotencyKey", idempotencyKey)).first();
            if (existingRecord == null || existingRecord.getDate("expiresAt").toInstant().isBefore(now)) {
                try (ClientSession session = mongoClient.startSession()) {
                    idempotencyCollection.deleteOne(session, Filters.eq("idempotencyKey", idempotencyKey));
                }
                idempotencyCollection.insertOne(marker);
                return new AcquireResult.Acquired();
            }
            if (!requestHash.equals(existingRecord.getString("requestHash"))) {
                return new AcquireResult.PayloadMismatch();
            }
            if (!"COMPLETED".equals(existingRecord.getString("status"))) {
                return new AcquireResult.InFlight();
            }
            return new AcquireResult.Replay(new StoredResponse(
                    existingRecord.getInteger("statusCode"),
                    existingRecord.getString("bodyJson"),
                    requestHash));
        }
    }

    @Override
    public void complete(TenantId tenantId, String idempotencyKey, StoredResponse response, Duration ttl) {
        try (ClientSession session = mongoClient.startSession()) {
            scopedDb().collection(IDEMPOTENCY_COLLECTION).updateOne(
                    session,
                    Filters.eq("idempotencyKey", idempotencyKey),
                    Updates.combine(
                            Updates.set("status", "COMPLETED"),
                            Updates.set("statusCode", response.statusCode()),
                            Updates.set("bodyJson", response.bodyJson()),
                            Updates.set("expiresAt", Date.from(Instant.now().plus(ttl)))));
        }
    }

    @Override
    public void abort(TenantId tenantId, String idempotencyKey) {
        try (ClientSession session = mongoClient.startSession()) {
            scopedDb().collection(IDEMPOTENCY_COLLECTION)
                    .deleteOne(session, Filters.and(
                            Filters.eq("idempotencyKey", idempotencyKey),
                            Filters.eq("status", "IN_FLIGHT")));
        }
    }

    @Override
    public List<OutboxMessage> claimPending(String workerId, Duration lease, int batchSize) {
        return outboxStore().claimPending(workerId, lease, batchSize);
    }

    @Override
    public void markSent(String eventId) {
        outboxStore().markSent(eventId);
    }

    @Override
    public void markFailed(String eventId, int attempt, int maxAttempts, Duration backoff, String error) {
        outboxStore().markFailed(eventId, attempt, maxAttempts, backoff, error);
    }

    private TenantScopedDatabase scopedDb() {
        MongoDatabase mongoDatabase = mongoClient.getDatabase(databaseName).withCodecRegistry(codecRegistry);
        return new TenantScopedDatabase(mongoDatabase);
    }

    private OutboxStore outboxStore() {
        return OutboxStore.from(mongoClient.getDatabase(databaseName), OUTBOX_COLLECTION, Clock.systemUTC());
    }

    private void migrateV1(MongoDatabase mongoDatabase) {
        TenantScopedDatabase scopedDatabase = new TenantScopedDatabase(mongoDatabase);
        Document paymentValidator = Document.parse("""
                {
                  "$jsonSchema": {
                    "bsonType": "object",
                    "required": ["_id", "tenantId", "customerId", "amount", "stateType", "schemaVersion"],
                    "properties": {
                      "tenantId": { "bsonType": "string" },
                      "amount": {
                        "bsonType": "object",
                        "required": ["amount", "currency"],
                        "properties": {
                          "amount": { "bsonType": "decimal" },
                          "currency": { "bsonType": "string" }
                        }
                      },
                      "schemaVersion": { "bsonType": "int", "minimum": 1 }
                    }
                  }
                }
                """);
        scopedDatabase.createCollectionIfAbsent(PAYMENTS_COLLECTION, paymentValidator, ValidationLevel.MODERATE);
        scopedDatabase.createIndex(PAYMENTS_COLLECTION, Indexes.compoundIndex(Indexes.ascending("tenantId"), Indexes.ascending("_id")));
        scopedDatabase.createIndex(
                IDEMPOTENCY_COLLECTION,
                Indexes.compoundIndex(Indexes.ascending("tenantId"), Indexes.ascending("idempotencyKey")),
                new IndexOptions().unique(true));
        scopedDatabase.createIndex(
                IDEMPOTENCY_COLLECTION,
                Indexes.ascending("expiresAt"),
                new IndexOptions().expireAfter(0L, TimeUnit.SECONDS));
        scopedDatabase.createIndex(
                OUTBOX_COLLECTION,
                Indexes.compoundIndex(Indexes.ascending("status"), Indexes.ascending("nextAttemptAt")));
    }

    public static byte[] serializeAvro(PaymentDomainEvent event) {
        PaymentEventV1 paymentEvent = PaymentEventV1.newBuilder()
                .setEventId(event.eventId())
                .setEventType(PaymentEventType.valueOf(event.type().name()))
                .setOccurredAtEpochMs(event.occurredAt().toEpochMilli())
                .setTenantId(event.tenantId())
                .setCorrelationId(event.correlationId())
                .setPaymentId(event.paymentId())
                .setCustomerId(event.customerId())
                .setAmountDecimal(event.amount().amount().toPlainString())
                .setCurrency(event.amount().currency().getCurrencyCode())
                .setRiskScore(event.riskScore())
                .setReason(event.reason())
                .build();
        return AvroBinaryCodec.encode(paymentEvent, PaymentEventV1.class);
    }

    private static Document toDocument(Payment payment) {
        Document paymentDocument = new Document("_id", payment.paymentId())
                .append("tenantId", payment.tenantId().value())
                .append("customerId", payment.customerId())
                .append("amount", payment.amount())
                .append("referenceId", payment.referenceId())
                .append("version", payment.version())
                .append("createdAt", Date.from(payment.createdAt()))
                .append("updatedAt", Date.from(payment.updatedAt()))
                .append("schemaVersion", payment.schemaVersion());
        switch (payment.state()) {
            case PaymentState.Initiated() -> paymentDocument.append("stateType", "INITIATED");
            case PaymentState.Authorized(int score) ->
                    paymentDocument.append("stateType", "AUTHORIZED").append("riskScore", score);
            case PaymentState.Captured(Money capturedAmount, int score) ->
                    paymentDocument.append("stateType", "CAPTURED").append("capturedAmount", capturedAmount).append("riskScore", score);
            case PaymentState.Voided(String reason, int score) ->
                    paymentDocument.append("stateType", "VOIDED").append("reason", reason).append("riskScore", score);
            case PaymentState.RefundRequested(Money capturedAmount, Money refundedAmount, String reason, int score) ->
                    paymentDocument.append("stateType", "REFUND_REQUESTED")
                            .append("capturedAmount", capturedAmount)
                            .append("refundedAmount", refundedAmount)
                            .append("reason", reason)
                            .append("riskScore", score);
            case PaymentState.Failed(String reason, Integer score) ->
                    paymentDocument.append("stateType", "FAILED").append("reason", reason).append("riskScore", score);
        }
        return paymentDocument;
    }

    private static Payment fromDocument(Document paymentDocument) {
        Money amount = readMoney(paymentDocument, "amount");
        String stateType = paymentDocument.getString("stateType");
        PaymentState state = switch (stateType) {
            case "INITIATED" -> new PaymentState.Initiated();
            case "AUTHORIZED" -> new PaymentState.Authorized(paymentDocument.getInteger("riskScore"));
            case "CAPTURED" -> new PaymentState.Captured(
                    readMoney(paymentDocument, "capturedAmount"), paymentDocument.getInteger("riskScore"));
            case "VOIDED" -> new PaymentState.Voided(paymentDocument.getString("reason"), paymentDocument.getInteger("riskScore"));
            case "REFUND_REQUESTED" -> new PaymentState.RefundRequested(
                    readMoney(paymentDocument, "capturedAmount"),
                    readMoney(paymentDocument, "refundedAmount"),
                    paymentDocument.getString("reason"),
                    paymentDocument.getInteger("riskScore"));
            case "FAILED" -> new PaymentState.Failed(paymentDocument.getString("reason"), paymentDocument.getInteger("riskScore"));
            default -> throw new IllegalStateException("Unknown stateType: " + stateType);
        };
        return new Payment(
                paymentDocument.getString("_id"),
                new TenantId(paymentDocument.getString("tenantId")),
                paymentDocument.getString("customerId"),
                amount,
                paymentDocument.getString("referenceId"),
                state,
                paymentDocument.getLong("version"),
                paymentDocument.getDate("createdAt").toInstant(),
                paymentDocument.getDate("updatedAt").toInstant(),
                paymentDocument.getInteger("schemaVersion", 1));
    }

    private static Money readMoney(Document document, String fieldName) {
        Object rawValue = document.get(fieldName);
        if (rawValue instanceof Money money) {
            return money;
        }
        if (rawValue instanceof Document moneyDocument) {
            org.bson.types.Decimal128 amountDecimal = moneyDocument.get("amount", org.bson.types.Decimal128.class);
            String currencyCode = moneyDocument.getString("currency");
            if (amountDecimal != null && currencyCode != null) {
                return new Money(amountDecimal.bigDecimalValue(), java.util.Currency.getInstance(currencyCode));
            }
        }
        throw new IllegalStateException("Corrupt or missing Money field: " + fieldName);
    }
}
