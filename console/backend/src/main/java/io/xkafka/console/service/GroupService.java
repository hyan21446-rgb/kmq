package io.xkafka.console.service;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Service;

import java.util.*;

/**
 * Consumer-group view: membership from describeConsumerGroups plus the
 * logical/committed offset pair per partition. The reset operation goes
 * through alterConsumerGroupOffsets — one of the whitelisted mutations,
 * always audited, requiring the group to be empty of members (a live
 * member would overwrite the reset on its next commit).
 */
@Service
public class GroupService {

    private final AdminClient admin;

    public GroupService(AdminClient admin) {
        this.admin = admin;
    }

    public record GroupRow(String groupId, String state, int members, String assignment) {
    }

    public record OffsetRow(String topic, int partition, long committed, long end, long lag) {
    }

    public List<GroupRow> groups() throws Exception {
        Collection<ConsumerGroupListing> listings = admin.listConsumerGroups().all().get();
        if (listings.isEmpty()) {
            return List.of();
        }
        List<String> ids = listings.stream().map(ConsumerGroupListing::groupId).sorted().toList();
        Map<String, ConsumerGroupDescription> described =
                admin.describeConsumerGroups(ids).all().get();
        return ids.stream().map(id -> {
            ConsumerGroupDescription d = described.get(id);
            int members = d == null ? 0 : d.members().size();
            String state = d == null ? "unknown" : String.valueOf(d.state());
            String assignment = d == null ? "" : d.partitionAssignor();
            return new GroupRow(id, state, members, assignment);
        }).toList();
    }

    public List<OffsetRow> offsets(String groupId) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed =
                admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get();
        if (committed.isEmpty()) {
            return List.of();
        }
        // Logical end offsets for the same partitions in one call.
        Map<TopicPartition, OffsetSpec> specs = new HashMap<>();
        committed.keySet().forEach(tp -> specs.put(tp, OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends =
                admin.listOffsets(specs).all().get();
        List<OffsetRow> rows = new ArrayList<>();
        // TopicPartition is not Comparable - sort after mapping, not via TreeMap.
        committed.entrySet().stream()
                .sorted((a, b) -> {
                    int byTopic = a.getKey().topic().compareTo(b.getKey().topic());
                    return byTopic != 0 ? byTopic
                            : Integer.compare(a.getKey().partition(), b.getKey().partition());
                })
                .forEach((e) -> {
                    TopicPartition tp = e.getKey();
                    OffsetAndMetadata off = e.getValue();
                    long end = ends.containsKey(tp) ? ends.get(tp).offset() : -1;
                    long pos = off == null ? -1 : off.offset();
                    rows.add(new OffsetRow(tp.topic(), tp.partition(), pos, end,
                            pos < 0 || end < 0 ? -1 : end - pos));
                });
        return rows;
    }

    /** Reset committed offsets for one group. Caller audits. */
    public Map<TopicPartition, OffsetAndMetadata> reset(String groupId, String topic,
                                                        List<Integer> partitions, String to)
            throws Exception {
        Map<TopicPartition, OffsetSpec> specs = new HashMap<>();
        for (int p : partitions) {
            OffsetSpec spec = switch (to) {
                case "earliest" -> OffsetSpec.earliest();
                case "latest" -> OffsetSpec.latest();
                default -> null;
            };
            if (spec == null) {
                throw new IllegalArgumentException("reset target must be earliest or latest");
            }
            specs.put(new TopicPartition(topic, p), spec);
        }
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> targets =
                admin.listOffsets(specs).all().get();
        Map<TopicPartition, OffsetAndMetadata> commits = new HashMap<>();
        targets.forEach((tp, info) -> commits.put(tp, new OffsetAndMetadata(info.offset())));
        admin.alterConsumerGroupOffsets(groupId, commits).all().get();
        return commits;
    }
}
