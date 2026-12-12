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
        } catch (RuntimeException ex) {
            log.error("Task execution failed: taskId={}, eventId={}, executionId={}",
                task.id(), task.eventId(), task.executionId(), ex);
            throw ex;
        } finally {
            taskMetrics.recordExecutionDuration(System.nanoTime() - started);
        }
    }

    private void executeTask(TaskRun task) {
        log.info("Executing task: taskId={}, eventId={}, executionId={}",
            task.id(), task.eventId(), task.executionId());
        var elapsed = 0L;
        while (elapsed < task.duration()) {
            var executionTime = Math.min(task.duration() - elapsed, updateDelayMs);
            try {
                Thread.sleep(executionTime);
            } catch (InterruptedException ex) {
                log.warn("Execution interrupted: taskId={}, eventId={}, executionId={}",
                    task.id(), task.eventId(), task.executionId(), ex);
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
                        "Execution no longer active: taskId={}, eventId={}, executionId={}",
                        task.id(), task.eventId(), task.executionId()
                    );
                    return;
                }
            } catch (DataAccessException | TransactionException ex) {
                taskMetrics.recordProgressUpdateError();
                log.error("Cannot save progress: taskId={}, eventId={}, executionId={}",
                    task.id(), task.eventId(), task.executionId(), ex);
            } catch (Exception ex) {
                log.error("Error during task execution: taskId={}, eventId={}, executionId={}",
                    task.id(), task.eventId(), task.executionId(), ex);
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
            if (taskUpdateService.finishExecution(task, status, progress, result)) {
                log.info("Finished task: taskId={}, eventId={}, executionId={}, status={}",
                    task.id(), task.eventId(), task.executionId(), status);
            } else {
                log.warn("Result not saved; execution no longer active: taskId={}, eventId={}, executionId={}",
                    task.id(), task.eventId(), task.executionId());
            }
        } catch (DataAccessException | TransactionException ex) {
            taskMetrics.recordTaskUpdateError();
            throw ex;
        }
    }

    private int elapsedToProgress(TaskRun task, long elapsed) {
        return (int) Math.min(elapsed * 100L / task.duration(), 100L);
    }
}
