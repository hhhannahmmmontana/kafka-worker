package com.volodya.kafkaworker.application.services;

import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.ArrayDeque;
import java.util.concurrent.TimeUnit;
import java.util.function.DoubleSupplier;

@Service
@RequiredArgsConstructor
@Slf4j
public class TaskAlertService {

    private final TaskQueryService queries;
    private final MeterRegistry registry;

    @Value("${application.alerts.check-delay-ms:10000}")
    private long checkDelayMs;
    @Value("${application.alerts.queue.max-wait-seconds:60}")
    private long queueMaxWaitSeconds;
    @Value("${application.alerts.queue.hold-ms:120000}")
    private long queueHoldMs;
    @Value("${application.alerts.expired-leases.threshold:1}")
    private long expiredLeaseThreshold;
    @Value("${application.alerts.expired-leases.hold-ms:15000}")
    private long expiredLeaseHoldMs;
    @Value("${application.alerts.result-errors.threshold:1}")
    private long resultErrorThreshold;
    @Value("${application.alerts.result-errors.window-ms:60000}")
    private long resultErrorWindowMs;
    @Value("${application.alerts.connection-timeouts.threshold:1}")
    private long connectionTimeoutThreshold;
    @Value("${application.alerts.connection-timeouts.window-ms:60000}")
    private long connectionTimeoutWindowMs;

    private final AlertState queue = new AlertState();
    private final AlertState leases = new AlertState();
    private final AlertState resultErrors = new AlertState();
    private final AlertState connectionTimeouts = new AlertState();
    private final CounterWindow resultWindow = new CounterWindow();
    private final CounterWindow connectionWindow = new CounterWindow();

    @PostConstruct
    public void validate() {
        if (checkDelayMs <= 0 || queueMaxWaitSeconds <= 0 || queueHoldMs < 0
            || expiredLeaseThreshold <= 0 || expiredLeaseHoldMs < 0
            || resultErrorThreshold <= 0 || connectionTimeoutThreshold <= 0
            || resultErrorWindowMs < checkDelayMs || connectionTimeoutWindowMs < checkDelayMs) {
            throw new IllegalArgumentException("Alert thresholds and check delay must be positive; "
                + "holds must be non-negative and windows must be at least check-delay-ms");
        }
    }

    // shortcut: alerts and counter windows are local to this process; use an external monitor for cross-instance alerts.
    @Scheduled(fixedDelayString = "${application.alerts.check-delay-ms:10000}",
        initialDelayString = "${application.alerts.check-delay-ms:10000}")
    public void checkAlerts() {
        // Check local counters first, even when database queries subsequently fail or wait for a connection.
        check("result-save-errors", resultErrors,
            () -> resultWindow.sample(counterTotal("task.update.errors", "phase", "result"),
                System.nanoTime(), resultErrorWindowMs), resultErrorThreshold, 0);
        check("connection-timeouts", connectionTimeouts,
            () -> connectionWindow.sample(counterTotal("hikaricp.connections.timeout"),
                System.nanoTime(), connectionTimeoutWindowMs), connectionTimeoutThreshold, 0);
        check("queue-wait", queue, queries::oldestNewTaskAgeSeconds, queueMaxWaitSeconds, queueHoldMs);
        check("expired-leases", leases, queries::countExpiredLeases, expiredLeaseThreshold, expiredLeaseHoldMs);
    }

    private double counterTotal(String name, String... tags) {
        var counters = registry.find(name).tags(tags).counters();
        if (counters.isEmpty()) {
            throw new IllegalStateException("Metric not available: " + name);
        }
        return counters.stream().mapToDouble(counter -> counter.count()).sum();
    }

    private void check(String name, AlertState state, DoubleSupplier measurement, double threshold, long holdMs) {
        try {
            double value = measurement.getAsDouble();
            if (!Double.isFinite(value) || value < 0) {
                throw new IllegalStateException("Invalid metric value: " + value);
            }
            if (state.unavailable) {
                log.info("Alert measurement restored: alert={}", name);
                state.unavailable = false;
            }
            int transition = state.update(value >= threshold, System.nanoTime(), holdMs);
            if (transition > 0) {
                log.warn("Alert raised: alert={}, value={}, threshold={}", name, value, threshold);
            } else if (transition < 0) {
                log.info("Alert resolved: alert={}, value={}, threshold={}", name, value, threshold);
            }
        } catch (RuntimeException ex) {
            state.sinceNanos = null;
            if (!state.unavailable) {
                log.warn("Cannot evaluate alert: alert={}", name, ex);
                state.unavailable = true;
            }
            // A failed measurement must not resolve an active alert.
        }
    }

    static final class AlertState {
        private Long sinceNanos;
        private boolean active;
        private boolean unavailable;

        int update(boolean breached, long now, long holdMs) {
            if (!breached) {
                sinceNanos = null;
                if (active) {
                    active = false;
                    return -1;
                }
                return 0;
            }
            if (sinceNanos == null) {
                sinceNanos = now;
            }
            if (!active && now - sinceNanos >= TimeUnit.MILLISECONDS.toNanos(holdMs)) {
                active = true;
                return 1;
            }
            return 0;
        }
    }

    static final class CounterWindow {
        private record Sample(long at, double delta) {}
        private final ArrayDeque<Sample> samples = new ArrayDeque<>();
        private double previous;

        double sample(double total, long now, long windowMs) {
            if (!Double.isFinite(total) || total < 0) {
                throw new IllegalStateException("Invalid counter value: " + total);
            }
            double delta = total >= previous ? total - previous : total;
            previous = total;
            // Counter increments are dated at observation time, with check-delay-ms precision.
            if (delta > 0) {
                samples.addLast(new Sample(now, delta));
            }
            long windowNanos = TimeUnit.MILLISECONDS.toNanos(windowMs);
            while (!samples.isEmpty() && now - samples.getFirst().at() >= windowNanos) {
                samples.removeFirst();
            }
            return samples.stream().mapToDouble(Sample::delta).sum();
        }
    }
}
