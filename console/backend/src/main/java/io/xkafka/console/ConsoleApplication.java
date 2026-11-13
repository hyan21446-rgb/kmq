package io.xkafka.console;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import java.time.Duration;
import java.util.Map;

/**
 * Operator console for xkafka.
 *
 * Scope contract (deliberate): observe everything, mutate through a
 * whitelist (create/delete topics, reset consumer-group offsets). The
 * console never touches the host — broker processes belong to
 * systemd/k8s, not to a web page — and never auto-decides fault
 * recovery; destructive actions always pass an explicit confirmation
 * in the UI and land in the audit trail.
 */
@SpringBootApplication
public class ConsoleApplication {

    public static void main(String[] args) {
        SpringApplication.run(ConsoleApplication.class, args);
    }

    @Bean(destroyMethod = "close")
    public AdminClient adminClient(@Value("${xkafka.bootstrap}") String bootstrap) {
        return AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 15_000,
                // KIP-714 telemetry probes hit an unknown API; xkafka closes
                // such connections, which kills the shared admin connection.
                AdminClientConfig.ENABLE_METRICS_PUSH_CONFIG, false
        ));
    }

    /** How long a per-broker TCP probe may take before we call it down. */
    public static final Duration PROBE_TIMEOUT = Duration.ofMillis(1200);
}
