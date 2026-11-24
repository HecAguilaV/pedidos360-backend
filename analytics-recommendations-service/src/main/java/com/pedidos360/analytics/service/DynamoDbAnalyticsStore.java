package com.pedidos360.analytics.service;

import com.pedidos360.analytics.model.AlertaFraudeEntity;
import com.pedidos360.analytics.model.InteraccionEntity;
import com.pedidos360.analytics.model.RecomendacionEntity;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Repository;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbEnhancedClient;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbTable;
import software.amazon.awssdk.enhanced.dynamodb.Key;
import software.amazon.awssdk.enhanced.dynamodb.TableSchema;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryConditional;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

@Repository
public class DynamoDbAnalyticsStore {

    private static final Logger log = LoggerFactory.getLogger(DynamoDbAnalyticsStore.class);
    private static final long COOLDOWN_MS = 15_000L;

    public static final String TABLE_INTERACTIONS = "Pedidos360_Interacciones";
    public static final String TABLE_RECOMMENDATIONS = "Pedidos360_Recomendaciones";
    public static final String TABLE_FRAUD_ALERTS = "Pedidos360_AlertasFraude";

    private final DynamoDbClient dynamoDbClient;
    private final DynamoDbTable<InteraccionEntity> interactionsTable;
    private final DynamoDbTable<RecomendacionEntity> recommendationsTable;
    private final DynamoDbTable<AlertaFraudeEntity> fraudAlertsTable;
    private final AtomicBoolean connected = new AtomicBoolean(false);
    private final AtomicBoolean tablesReady = new AtomicBoolean(false);
    private final AtomicLong retryAfterEpochMs = new AtomicLong(0L);

    @Value("${aws.dynamodb.endpoint:}")
    private String dynamoEndpoint;

    public DynamoDbAnalyticsStore(DynamoDbClient dynamoDbClient, DynamoDbEnhancedClient enhancedClient) {
        this.dynamoDbClient = dynamoDbClient;
        this.interactionsTable = enhancedClient.table(TABLE_INTERACTIONS, TableSchema.fromBean(InteraccionEntity.class));
        this.recommendationsTable = enhancedClient.table(TABLE_RECOMMENDATIONS, TableSchema.fromBean(RecomendacionEntity.class));
        this.fraudAlertsTable = enhancedClient.table(TABLE_FRAUD_ALERTS, TableSchema.fromBean(AlertaFraudeEntity.class));
    }

    @PostConstruct
    public void initTables() {
        if (isCoolingDown()) {
            return;
        }
        try {
            ensureTable(TABLE_INTERACTIONS, "clientId", ScalarAttributeType.S, "timestamp", ScalarAttributeType.N);
            ensureTable(TABLE_RECOMMENDATIONS, "clientId", ScalarAttributeType.S, "rankPosition", ScalarAttributeType.N);
            ensureTable(TABLE_FRAUD_ALERTS, "clientId", ScalarAttributeType.S, "timestamp", ScalarAttributeType.N);
            tablesReady.set(true);
            connected.set(true);
            retryAfterEpochMs.set(0L);
            log.info("DynamoDB tables ready (endpoint={})", (dynamoEndpoint == null || dynamoEndpoint.isBlank()) ? "AWS" : dynamoEndpoint);
        } catch (Exception ex) {
            markUnavailable("initTables", ex);
            log.warn("DynamoDB initialization deferred/unavailable (fallback cache remains active): {}", ex.getMessage());
        }
    }

    private boolean ensureAvailableAndInitialized() {
        if (isCoolingDown()) {
            return false;
        }
        if (!tablesReady.get()) {
            initTables();
        }
        return tablesReady.get() && !isCoolingDown();
    }

    private boolean isCoolingDown() {
        return System.currentTimeMillis() < retryAfterEpochMs.get();
    }

    private void markUnavailable(String operation, Exception ex) {
        connected.set(false);
        retryAfterEpochMs.set(System.currentTimeMillis() + COOLDOWN_MS);
        log.debug("DynamoDB {} unavailable, entering {}ms fallback cooldown: {}", operation, COOLDOWN_MS, ex.getMessage());
    }

    private void ensureTable(
            String tableName,
            String pkName,
            ScalarAttributeType pkType,
            String skName,
            ScalarAttributeType skType) {
        try {
            dynamoDbClient.describeTable(DescribeTableRequest.builder().tableName(tableName).build());
        } catch (ResourceNotFoundException notFound) {
            dynamoDbClient.createTable(CreateTableRequest.builder()
                    .tableName(tableName)
                    .keySchema(
                            KeySchemaElement.builder().attributeName(pkName).keyType(KeyType.HASH).build(),
                            KeySchemaElement.builder().attributeName(skName).keyType(KeyType.RANGE).build()
                    )
                    .attributeDefinitions(
                            AttributeDefinition.builder().attributeName(pkName).attributeType(pkType).build(),
                            AttributeDefinition.builder().attributeName(skName).attributeType(skType).build()
                    )
                    .billingMode(BillingMode.PAY_PER_REQUEST)
                    .build());
            log.info("Created DynamoDB table: {}", tableName);
        }
    }

    public boolean isConnected() {
        return connected.get();
    }

    public void saveInteraction(InteraccionEntity entity) {
        if (!ensureAvailableAndInitialized()) {
            return;
        }
        try {
            interactionsTable.putItem(entity);
            connected.set(true);
        } catch (Exception ex) {
            markUnavailable("saveInteraction", ex);
        }
    }

    public List<InteraccionEntity> findInteractionsByClient(String clientId) {
        if (!ensureAvailableAndInitialized()) {
            return List.of();
        }
        try {
            QueryConditional conditional = QueryConditional.keyEqualTo(Key.builder().partitionValue(clientId).build());
            List<InteraccionEntity> result = interactionsTable.query(conditional).items().stream().toList();
            connected.set(true);
            return result;
        } catch (Exception ex) {
            markUnavailable("findInteractionsByClient", ex);
            return List.of();
        }
    }

    public void replaceRecommendations(String clientId, List<RecomendacionEntity> topRecommendations) {
        if (!ensureAvailableAndInitialized()) {
            return;
        }
        try {
            QueryConditional conditional = QueryConditional.keyEqualTo(Key.builder().partitionValue(clientId).build());
            for (RecomendacionEntity existing : recommendationsTable.query(conditional).items()) {
                recommendationsTable.deleteItem(Key.builder()
                        .partitionValue(existing.getClientId())
                        .sortValue(existing.getRankPosition())
                        .build());
            }
            for (RecomendacionEntity rec : topRecommendations) {
                recommendationsTable.putItem(rec);
            }
            connected.set(true);
        } catch (Exception ex) {
            markUnavailable("replaceRecommendations", ex);
        }
    }

    public List<RecomendacionEntity> findRecommendationsByClient(String clientId) {
        if (!ensureAvailableAndInitialized()) {
            return List.of();
        }
        try {
            QueryConditional conditional = QueryConditional.keyEqualTo(Key.builder().partitionValue(clientId).build());
            List<RecomendacionEntity> result = recommendationsTable.query(conditional).items().stream().toList();
            connected.set(true);
            return result;
        } catch (Exception ex) {
            markUnavailable("findRecommendationsByClient", ex);
            return List.of();
        }
    }

    public void saveFraudAlert(AlertaFraudeEntity entity) {
        if (!ensureAvailableAndInitialized()) {
            return;
        }
        try {
            fraudAlertsTable.putItem(entity);
            connected.set(true);
        } catch (Exception ex) {
            markUnavailable("saveFraudAlert", ex);
        }
    }
}
