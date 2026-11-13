package io.xkafka.console.service;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.springframework.stereotype.Service;

import io.xkafka.console.ConsoleApplication;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;

/**
 * Aggregates the cluster picture through the Kafka admin protocol:
 * brokers and controller from describeCluster, structural topic health
 * from describeTopics (leader/ISR per partition), plus a raw TCP probe
 * per broker — the deployment-topology row an operator scans first
 * when a node is suspect.
 */
@Service
public class ClusterService {

    private final AdminClient admin;

    public ClusterService(AdminClient admin) {
        this.admin = admin;
    }

    /** Controllers reuse the shared client for whitelisted mutations. */
    public AdminClient admin() {
        return admin;
    }

    public record BrokerRow(int id, String host, int port, boolean controller, boolean reachable) {
    }

    public record PartitionRow(int partition, int leader, int leaderEpoch, int isr, int replicas, String state) {
    }

    public record TopicRow(String name, boolean internal, List<PartitionRow> partitions,
                           int underReplicated, int leaderless) {
    }

    public record ClusterView(String controllerHost, List<BrokerRow> brokers) {
    }

    public ClusterView cluster() throws Exception {
        // Back on the native path: the broker now implements DescribeCluster
        // v0-v4 to spec, so the admin client's controller/node answer is
        // authoritative again (the describeTopics-aggregation detour this
        // method used to carry is retired).
        DescribeClusterResult d = admin.describeCluster(new DescribeClusterOptions());
        Node controller = d.controller().get();
        Collection<Node> nodes = d.nodes().get();
        List<BrokerRow> rows = new ArrayList<>();
        for (Node n : nodes) {
            rows.add(new BrokerRow(n.id(), n.host(), n.port(),
                    controller != null && n.id() == controller.id(),
                    probe(n.host(), n.port())));
        }
        rows.sort(java.util.Comparator.comparingInt(BrokerRow::id));
        String controllerHost = controller == null || controller.id() < 0
                ? "none" : controller.id() + " (" + controller.host() + ")";
        return new ClusterView(controllerHost, rows);
    }

    /** Raw TCP connect with a short deadline: is anything listening. */
    private boolean probe(String host, int port) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), (int) ConsoleApplication.PROBE_TIMEOUT.toMillis());
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    public List<TopicRow> topics() throws Exception {
        Set<String> names = admin.listTopics().names().get();
        if (names.isEmpty()) {
            return List.of();
        }
        Map<String, TopicDescription> described =
                admin.describeTopics(names).allTopicNames().get();
        Map<String, TopicRow> sorted = new TreeMap<>();
        int underReplicated;
        int leaderless;
        for (Map.Entry<String, TopicDescription> e : described.entrySet()) {
            List<PartitionRow> parts = new ArrayList<>();
            underReplicated = 0;
            leaderless = 0;
            for (org.apache.kafka.common.TopicPartitionInfo p : e.getValue().partitions()) {
                int leader = p.leader() == null ? -1 : p.leader().id();
                String state;
                if (leader < 0) {
                    state = "LEADERLESS";
                    leaderless++;
                } else if (p.isr().size() < p.replicas().size()) {
                    state = "UNDER-REPLICATED";
                    underReplicated++;
                } else {
                    state = "ok";
                }
                parts.add(new PartitionRow(p.partition(), leader,
                        0, p.isr().size(), p.replicas().size(), state));
            }
            sorted.put(e.getKey(), new TopicRow(e.getKey(), e.getValue().isInternal(),
                    parts, underReplicated, leaderless));
        }
        return List.copyOf(sorted.values());
    }

    public Map<String, Object> overview() {
        // Header cards: counts + the two SLO numbers, mirroring the
        // broker dashboard so both views tell the same story.
        Map<String, Object> out = new HashMap<>();
        try {
            ClusterView c = cluster();
            List<TopicRow> t = topics();
            out.put("brokers", c.brokers().size());
            out.put("brokersUp", c.brokers().stream().filter(BrokerRow::reachable).count());
            out.put("controller", c.controllerHost());
            out.put("topics", t.size());
            out.put("underReplicated", t.stream().mapToInt(TopicRow::underReplicated).sum());
            out.put("leaderless", t.stream().mapToInt(TopicRow::leaderless).sum());
            out.put("ok", true);
        } catch (Exception e) {
            out.put("ok", false);
            out.put("error", unwrap(e).getMessage());
        }
        return out;
    }

    public static Throwable unwrap(Throwable t) {
        return t instanceof ExecutionException && t.getCause() != null ? t.getCause() : t;
    }
}
