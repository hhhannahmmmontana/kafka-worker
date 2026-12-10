package com.volodya.kafkaworker.application.services;

import com.volodya.kafkaworker.application.entites.TaskRun;
import com.volodya.kafkaworker.application.metrics.TaskMetrics;
import com.volodya.kafkaworker.persistence.entities.enums.TaskStatus;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionException;

@Service
@RequiredArgsConstructor
@Slf4j
public class TaskExecutionService {

    private final TaskUpdateService taskUpdateService;
    private final TaskMetrics taskMetrics;

    @Value("${application.task.update.delay-ms:1000}")
    private long updateDelayMs;

    @PostConstruct
    public void init() {
        if (updateDelayMs <= 0) {
            throw new IllegalArgumentException("application.task.update.delay-ms must be more than zero");
        }
    }

    public void executeNextTask(TaskRun task) {
        long started = System.nanoTime();
        try {
            executeTask(task);
        } finally {
            taskMetrics.recordExecutionDuration(System.nanoTime() - started);
        }
    }

    private void executeTask(TaskRun task) {
        log.info("Executing message №{} (eventId: {})", task.id(), task.executionId());
        var elapsed = 0L;
        while (elapsed < task.duration()) {
            var executionTime = Math.min(task.duration() - elapsed, updateDelayMs);
            try {
                Thread.sleep(executionTime);
            } catch (InterruptedException ex) {
                log.warn("Execution interrupted", ex);
                try {
                    failExecution(task, elapsed, ex.getMessage());
                } finally {
                    Thread.currentThread().interrupt();
                }
                return;
            }

            elapsed += executionTime;
            if (elapsed >= task.duration()) {
                break;
            }
            try {
                if (!taskUpdateService.updateProgress(task, elapsedToProgress(task, elapsed))) {
                    log.warn(
                        "Execution with id {} for task {} is not active anymore",
                        task.executionId(),
                        task.id()
                    );
                    return;
                }
            } catch (DataAccessException | TransactionException ex) {
                taskMetrics.recordProgressUpdateError();
                log.error("Can't save intermediate state of a task", ex);
            } catch (Exception ex) {
                log.error("Error occurred while completing the task {}", task.id(), ex);
                failExecution(
                    task,
                    elapsed,
                    "Unknown error occurred while completing the task"
                );
                return;
            }
        }

        finishExecution(
            task,
            TaskStatus.COMPLETED,
            100,
            "Task completed successfully"
        );
    }

    private void failExecution(TaskRun task, long elapsed, String result) {
        finishExecution(task, TaskStatus.FAILED, elapsedToProgress(task, elapsed), result);
    }

    private void finishExecution(TaskRun task, TaskStatus status, int progress, String result) {
        try {
            taskUpdateService.finishExecution(task, status, progress, result);
        } catch (DataAccessException | TransactionException ex) {
            taskMetrics.recordTaskUpdateError();
            throw ex;
        }
    }

    private int elapsedToProgress(TaskRun task, long elapsed) {
        return (int) Math.min(elapsed * 100L / task.duration(), 100L);
    }
}
