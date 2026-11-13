package io.xkafka.console.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;

/**
 * Every mutating call the console executes lands here: one JSON line to
 * stdout (join the broker's structured logs when containerized) and a
 * bounded in-memory ring the /api/audit view reads. Reads are not
 * audited — an operator's browsing is not a side effect.
 */
@Service
public class AuditService {

    private static final Logger log = LoggerFactory.getLogger(AuditService.class);
    private static final int CAP = 500;

    public record Entry(String ts, String action, Map<String, ?> params, String result) {
    }

    private final Deque<Entry> ring = new ArrayDeque<>();

    public void record(String action, Map<String, ?> params, String result) {
        Entry entry = new Entry(Instant.now().toString(), action, params, result);
        synchronized (ring) {
            ring.addFirst(entry);
            while (ring.size() > CAP) {
                ring.removeLast();
            }
        }
        log.info("console_audit action={} params={} result={}", action, params, result);
    }

    public List<Entry> recent(int limit) {
        synchronized (ring) {
            return ring.stream().limit(Math.max(1, limit)).toList();
        }
    }

    public List<Entry> snapshot() {
        synchronized (ring) {
            return new ArrayList<>(ring);
        }
    }
}
