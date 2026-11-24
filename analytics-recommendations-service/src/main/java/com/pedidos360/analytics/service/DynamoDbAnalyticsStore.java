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

@Repository
public class DynamoDbAnalyticsStore {

    private static final Logger log = LoggerFactory.getLogger(DynamoDbAnalyticsStore.class);

    public static final String TABLE_INTERACTIONS = "Pedidos360_Interacciones";
    public static final String TABLE_RECOMMENDATIONS = "Pedidos360_Recomendaciones";
    public static final String TABLE_FRAUD_ALERTS = "Pedidos360_AlertasFraude";

    private final DynamoDbClient dynamoDbClient;
    private final DynamoDbTable<InteraccionEntity> interactionsTable;
    private final DynamoDbTable<RecomendacionEntity> recommendationsTable;
    private final DynamoDbTable<AlertaFraudeEntity> fraudAlertsTable;
    private final AtomicBoolean connected = new AtomicBoolean(false);
    private final AtomicBoolean tablesReady = new AtomicBoolean(false);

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
        try {
            ensureTable(TABLE_INTERACTIONS, "clientId", ScalarAttributeType.S, "timestamp", ScalarAttributeType.N);
            ensureTable(TABLE_RECOMMENDATIONS, "clientId", ScalarAttributeType.S, "rankPosition", ScalarAttributeType.N);
            ensureTable(TABLE_FRAUD_ALERTS, "clientId", ScalarAttributeType.S, "timestamp", ScalarAttributeType.N);
            tablesReady.set(true);
            connected.set(true);
            log.info("DynamoDB tables ready (endpoint={})", (dynamoEndpoint == null || dynamoEndpoint.isBlank()) ? "AWS" : dynamoEndpoint);
        } catch (Exception ex) {
            connected.set(false);
            log.warn("DynamoDB initialization deferred/unavailable (fallback cache remains active): {}", ex.getMessage());
        }
    }

    private void ensureInitializedIfNeeded() {
        if (!tablesReady.get()) {
            initTables();
        }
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
        try {
            ensureInitializedIfNeeded();
            interactionsTable.putItem(entity);
            connected.set(true);
        } catch (Exception ex) {
            connected.set(false);
            log.debug("DynamoDB put interaction skipped ({}): {}", TABLE_INTERACTIONS, ex.getMessage());
        }
    }

    public List<InteraccionEntity> findInteractionsByClient(String clientId) {
        try {
            QueryConditional conditional = QueryConditional.keyEqualTo(Key.builder().partitionValue(clientId).build());
            List<InteraccionEntity> result = interactionsTable.query(conditional).items().stream().toList();
            connected.set(true);
            return result;
        } catch (Exception ex) {
            connected.set(false);
            log.debug("DynamoDB query interactions skipped: {}", ex.getMessage());
            return List.of();
        }
    }

    public void replaceRecommendations(String clientId, List<RecomendacionEntity> topRecommendations) {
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
            connected.set(false);
            log.debug("DynamoDB replace recommendations skipped: {}", ex.getMessage());
        }
    }

    public List<RecomendacionEntity> findRecommendationsByClient(String clientId) {
        try {
            QueryConditional conditional = QueryConditional.keyEqualTo(Key.builder().partitionValue(clientId).build());
            List<RecomendacionEntity> result = recommendationsTable.query(conditional).items().stream().toList();
            connected.set(true);
            return result;
        } catch (Exception ex) {
            connected.set(false);
            log.debug("DynamoDB query recommendations skipped: {}", ex.getMessage());
            return List.of();
        }
    }

    public void saveFraudAlert(AlertaFraudeEntity entity) {
        try {
            ensureInitializedIfNeeded();
            fraudAlertsTable.putItem(entity);
            connected.set(true);
        } catch (Exception ex) {
            connected.set(false);
            log.debug("DynamoDB put fraud alert skipped: {}", ex.getMessage());
        }
    }
}
