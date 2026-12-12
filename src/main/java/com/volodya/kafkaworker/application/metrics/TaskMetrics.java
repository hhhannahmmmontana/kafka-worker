package com.volodya.kafkaworker.application.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.concurrent.TimeUnit;
import java.time.Duration;

@Component
public class TaskMetrics {

    private final Counter optimisticLockConflicts;
    private final Counter newTasksCounter;
    private final Counter taskUpdateErrorCounter;
    private final Counter progressUpdateErrorCounter;
    private final Counter stuckTasksRecovered;
    private final Counter failedTasksRecovered;
    private final Timer executionDuration;
    private final Timer queueWait;

    public TaskMetrics(MeterRegistry registry) {
        queueWait = Timer.builder("task.queue.wait")
            .description("Time from readiness to claim for each committed execution attempt")
            .register(registry);
        stuckTasksRecovered = Counter.builder("task.recovered").tag("reason", "stuck").register(registry);
        failedTasksRecovered = Counter.builder("task.recovered").tag("reason", "failed").register(registry);
        executionDuration = Timer.builder("task.execution.duration")
            .description("Worker execution time per attempt, including final persistence")
            .register(registry);
        this.optimisticLockConflicts = Counter.builder("task.conflicts")
            .description("Number of optimistic lock conflicts")
            .register(registry);
        this.newTasksCounter = Counter.builder("task.new")
            .description("Number of new tasks produced")
            .register(registry);
        this.taskUpdateErrorCounter = Counter.builder("task.update.errors")
            .tag("phase", "result")
            .description("Number of task persistence errors")
            .register(registry);
        this.progressUpdateErrorCounter = Counter.builder("task.update.errors")
            .tag("phase", "progress")
            .description("Number of task persistence errors")
            .register(registry);
    }

    public void recordConflict() {
        optimisticLockConflicts.increment();
    }

    public void recordNewTask() {
        afterCommit(() -> newTasksCounter.increment());
    }

    public void recordRecovery(int affected, boolean stuck) {
        afterCommit(() -> (stuck ? stuckTasksRecovered : failedTasksRecovered).increment(affected));
    }

    public void recordExecutionDuration(long nanos) {
        executionDuration.record(nanos, TimeUnit.NANOSECONDS);
    }

    public void recordQueueWait(Duration wait) {
        // Readiness and claim timestamps may come from different machine clocks.
        Duration nonNegativeWait = wait.isNegative() ? Duration.ZERO : wait;
        afterCommit(() -> queueWait.record(nonNegativeWait));
    }

    private void afterCommit(Runnable action) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            action.run();
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                action.run();
            }
        });
    }

    public void recordTaskUpdateError() {
        taskUpdateErrorCounter.increment();
    }

    public void recordProgressUpdateError() {
        progressUpdateErrorCounter.increment();
    }
}
