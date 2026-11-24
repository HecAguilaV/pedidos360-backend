package com.pedidos360.analytics.service;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

@Service
public class KafkaAdminService {

    private static final long TIMEOUT_SECONDS = 8L;

    private final AdminClient adminClient;

    public KafkaAdminService(AdminClient adminClient) {
        this.adminClient = adminClient;
    }

    public List<Map<String, Object>> listTopics() throws Exception {
        Set<String> names = adminClient.listTopics().names().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        List<String> userTopics = names.stream()
                .filter(name -> !name.startsWith("__"))
                .sorted()
                .toList();
        if (userTopics.isEmpty()) {
            return List.of();
        }

        Map<String, TopicDescription> descriptions = adminClient.describeTopics(userTopics)
                .allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        List<ConfigResource> resources = userTopics.stream()
                .map(name -> new ConfigResource(ConfigResource.Type.TOPIC, name))
                .toList();
        Map<ConfigResource, Config> configs = adminClient.describeConfigs(resources)
                .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        List<Map<String, Object>> result = new ArrayList<>();
        for (String name : userTopics) {
            TopicDescription desc = descriptions.get(name);
            Config cfg = configs.get(new ConfigResource(ConfigResource.Type.TOPIC, name));
            int partitions = desc != null ? desc.partitions().size() : 0;
            int replicas = (desc != null && !desc.partitions().isEmpty())
                    ? desc.partitions().get(0).replicas().size() : 0;
            String retentionMs = readConfig(cfg, "retention.ms", "default");
            String cleanupPolicy = readConfig(cfg, "cleanup.policy", "delete");

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("name", name);
            row.put("partitions", partitions);
            row.put("replicationFactor", replicas);
            row.put("retentionMs", retentionMs);
            row.put("cleanupPolicy", cleanupPolicy);
            result.add(row);
        }
        return result;
    }

    public void createTopic(String name, int partitions, short replicationFactor, String retentionMs) throws Exception {
        NewTopic topic = new NewTopic(name.trim(), partitions, replicationFactor);
        if (retentionMs != null && !retentionMs.isBlank()) {
            topic.configs(Map.of("retention.ms", retentionMs.trim(), "cleanup.policy", "delete"));
        }
        adminClient.createTopics(List.of(topic)).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    public void updateTopicConfig(String name, Integer partitions, String retentionMs, String cleanupPolicy) throws Exception {
        if (partitions != null && partitions > 0) {
            Map<String, TopicDescription> current = adminClient.describeTopics(List.of(name))
                    .allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            int existing = current.get(name).partitions().size();
            if (partitions > existing) {
                adminClient.createPartitions(Map.of(name, NewPartitions.increaseTo(partitions)))
                        .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
        }

        Collection<AlterConfigOp> ops = new ArrayList<>();
        if (retentionMs != null && !retentionMs.isBlank()) {
            ops.add(new AlterConfigOp(new ConfigEntry("retention.ms", retentionMs.trim()), AlterConfigOp.OpType.SET));
        }
        if (cleanupPolicy != null && !cleanupPolicy.isBlank()) {
            ops.add(new AlterConfigOp(new ConfigEntry("cleanup.policy", cleanupPolicy.trim()), AlterConfigOp.OpType.SET));
        }
        if (!ops.isEmpty()) {
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
            adminClient.incrementalAlterConfigs(Map.of(resource, ops))
                    .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    public void deleteTopic(String name) throws Exception {
        adminClient.deleteTopics(List.of(name)).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    public List<Map<String, Object>> listConsumerGroups() throws Exception {
        List<String> groupIds = adminClient.listConsumerGroups().all()
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .stream()
                .map(g -> g.groupId())
                .sorted()
                .toList();
        if (groupIds.isEmpty()) {
            return List.of();
        }

        Map<String, ConsumerGroupDescription> descriptions = adminClient.describeConsumerGroups(groupIds)
                .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        List<Map<String, Object>> result = new ArrayList<>();
        for (String groupId : groupIds) {
            ConsumerGroupDescription desc = descriptions.get(groupId);
            Map<TopicPartition, OffsetAndMetadata> committedOffsets = adminClient
                    .listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata()
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            Map<TopicPartition, OffsetSpec> latestRequest = new LinkedHashMap<>();
            for (TopicPartition tp : committedOffsets.keySet()) {
                latestRequest.put(tp, OffsetSpec.latest());
            }
            Map<TopicPartition, Long> endOffsets = Collections.emptyMap();
            if (!latestRequest.isEmpty()) {
                Map<TopicPartition, org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo> infoMap =
                        adminClient.listOffsets(latestRequest).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                endOffsets = new LinkedHashMap<>();
                for (Map.Entry<TopicPartition, org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo> entry : infoMap.entrySet()) {
                    endOffsets.put(entry.getKey(), entry.getValue().offset());
                }
            }

            long totalLag = 0;
            List<Map<String, Object>> partitionLagList = new ArrayList<>();
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committedOffsets.entrySet()) {
                if (entry.getValue() == null) {
                    continue;
                }
                TopicPartition tp = entry.getKey();
                long currentOffset = entry.getValue().offset();
                long logEndOffset = endOffsets.getOrDefault(tp, currentOffset);
                long lag = Math.max(0L, logEndOffset - currentOffset);
                totalLag += lag;

                Map<String, Object> partRow = new LinkedHashMap<>();
                partRow.put("topic", tp.topic());
                partRow.put("partition", tp.partition());
                partRow.put("currentOffset", currentOffset);
                partRow.put("logEndOffset", logEndOffset);
                partRow.put("lag", lag);
                partitionLagList.add(partRow);
            }

            Map<String, Object> groupRow = new LinkedHashMap<>();
            groupRow.put("groupId", groupId);
            groupRow.put("state", desc != null ? desc.state().name() : "UNKNOWN");
            groupRow.put("members", desc != null ? desc.members().size() : 0);
            groupRow.put("totalLag", totalLag);
            groupRow.put("partitions", partitionLagList);
            result.add(groupRow);
        }
        return result;
    }

    private static String readConfig(Config cfg, String key, String fallback) {
        if (cfg == null) {
            return fallback;
        }
        ConfigEntry entry = cfg.get(key);
        return (entry != null && entry.value() != null) ? entry.value() : fallback;
    }
}
