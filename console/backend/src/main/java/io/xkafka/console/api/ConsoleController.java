package io.xkafka.console.api;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import io.xkafka.console.service.AuditService;
import io.xkafka.console.service.ClusterService;
import io.xkafka.console.service.GroupService;

import java.util.List;
import java.util.Map;

/**
 * The whole REST surface. Mutating endpoints are the whitelist —
 * create/delete topic, reset group offsets — and each one audits.
 * Nothing here starts or stops processes; brokers belong to the
 * orchestrator.
 */
@RestController
@RequestMapping("/api")
public class ConsoleController {

    private final ClusterService cluster;
    private final GroupService groups;
    private final AuditService audit;

    public ConsoleController(ClusterService cluster, GroupService groups, AuditService audit) {
        this.cluster = cluster;
        this.groups = groups;
        this.audit = audit;
    }

    // ---- reads ----

    @GetMapping("/overview")
    public Map<String, Object> overview() {
        return cluster.overview();
    }

    @GetMapping("/cluster")
    public ClusterService.ClusterView cluster() throws Exception {
        return cluster.cluster();
    }

    @GetMapping("/topics")
    public List<ClusterService.TopicRow> topics() throws Exception {
        return cluster.topics();
    }

    @GetMapping("/groups")
    public List<GroupService.GroupRow> groups() throws Exception {
        return groups.groups();
    }

    @GetMapping("/groups/{id}/offsets")
    public List<GroupService.OffsetRow> offsets(@PathVariable String id) throws Exception {
        return groups.offsets(id);
    }

    @GetMapping("/audit")
    public List<AuditService.Entry> audit(@RequestParam(defaultValue = "100") int limit) {
        return audit.recent(limit);
    }

    // ---- the mutation whitelist ----

    public record CreateTopicRequest(String name, int partitions, short replicationFactor) {
    }

    @PostMapping("/topics")
    public ResponseEntity<?> createTopic(@RequestBody CreateTopicRequest req) {
        if (req.name() == null || req.name().isBlank()
                || req.partitions() < 1 || req.replicationFactor() < 1) {
            return bad("name, partitions>=1 and replicationFactor>=1 are required");
        }
        try {
            cluster.admin().createTopics(List.of(new NewTopic(
                    req.name(), req.partitions(), req.replicationFactor()))).all().get();
            audit.record("topic-create",
                    Map.of("name", req.name(), "partitions", req.partitions(),
                           "rf", req.replicationFactor()), "ok");
            return ResponseEntity.ok(Map.of("ok", true));
        } catch (Exception e) {
            Throwable cause = ClusterService.unwrap(e);
            audit.record("topic-create",
                    Map.of("name", req.name()), "failed: " + cause.getMessage());
            return bad(cause.getMessage());
        }
    }

    @DeleteMapping("/topics/{name}")
    public ResponseEntity<?> deleteTopic(@PathVariable String name) {
        try {
            cluster.admin().deleteTopics(List.of(name)).all().get();
            audit.record("topic-delete", Map.of("name", name), "ok");
            return ResponseEntity.ok(Map.of("ok", true));
        } catch (Exception e) {
            Throwable cause = ClusterService.unwrap(e);
            audit.record("topic-delete", Map.of("name", name), "failed: " + cause.getMessage());
            return bad(cause.getMessage());
        }
    }

    public record ResetRequest(String topic, List<Integer> partitions, String to) {
    }

    @PostMapping("/groups/{id}/offsets")
    public ResponseEntity<?> resetOffsets(@PathVariable String id, @RequestBody ResetRequest req) {
        if (req.topic() == null || req.partitions() == null || req.partitions().isEmpty()
                || (!"earliest".equals(req.to()) && !"latest".equals(req.to()))) {
            return bad("topic, partitions and to=earliest|latest are required");
        }
        try {
            var committed = groups.reset(id, req.topic(), req.partitions(), req.to());
            audit.record("offset-reset",
                    Map.of("group", id, "topic", req.topic(),
                           "partitions", req.partitions(), "to", req.to()),
                    "ok (" + committed.size() + " partitions)");
            return ResponseEntity.ok(Map.of("ok", true, "partitions", committed.size()));
        } catch (Exception e) {
            Throwable cause = ClusterService.unwrap(e);
            audit.record("offset-reset",
                    Map.of("group", id, "topic", req.topic(), "to", String.valueOf(req.to())),
                    "failed: " + cause.getMessage());
            return bad(cause.getMessage());
        }
    }

    private ResponseEntity<Map<String, Object>> bad(String message) {
        return ResponseEntity.badRequest().body(Map.of("ok", false, "error", message));
    }
}
