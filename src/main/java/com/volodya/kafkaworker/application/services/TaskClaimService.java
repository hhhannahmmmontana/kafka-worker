package com.volodya.kafkaworker.application.services;

import com.volodya.kafkaworker.application.entites.TaskRun;
import com.volodya.kafkaworker.application.metrics.TaskMetrics;
import com.volodya.kafkaworker.persistence.entities.enums.TaskStatus;
import com.volodya.kafkaworker.persistence.repositories.TaskEntityJpaRepository;
import jakarta.persistence.OptimisticLockException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Recover;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class TaskClaimService {

    private final TaskEntityJpaRepository taskRepository;
    private final TaskMetrics taskMetrics;

    @Value("${application.claim-service.lease-buffer-ms:5000}")
    private int leaseBufferMs;

    @Retryable(
        retryFor = {
            OptimisticLockingFailureException.class,
            OptimisticLockException.class
        },
        maxAttempts = 3,
        listeners = "taskConflictListener",
        backoff = @Backoff(delay = 100, multiplier = 2, maxDelay = 1000)
    )
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public Optional<TaskRun> claimNextTask() {
        return taskRepository.findFirstByStatusOrderByCreatedAtAsc(TaskStatus.NEW)
            .map(taskEntity -> {
                Instant startedAt = Instant.now();
                taskEntity.setStatus(TaskStatus.IN_PROGRESS);
                taskEntity.setExecutionId(UUID.randomUUID());
                taskEntity.setStartedAt(startedAt);
                taskEntity.setProgress(0);
                taskEntity.setAttempts(taskEntity.getAttempts() + 1);
                taskEntity.setLeaseUntil(Instant.now().plusMillis(taskEntity.getDuration() + leaseBufferMs));
                taskRepository.saveAndFlush(taskEntity);
                taskMetrics.recordQueueWait(Duration.between(taskEntity.getReadyAt(), startedAt));

                return new TaskRun(
                    taskEntity.getId(),
                    taskEntity.getEventId(),
                    taskEntity.getExecutionId(),
                    taskEntity.getName(),
                    taskEntity.getDuration()
                );
            });
    }

    @Recover
    public Optional<TaskRun> recover(OptimisticLockingFailureException ex) {
        return recoverInternal(ex);
    }

    @Recover
    public Optional<TaskRun> recover(OptimisticLockException ex) {
        return recoverInternal(ex);
    }

    private Optional<TaskRun> recoverInternal(Exception ex) {
        log.warn("Optimistic lock failure", ex);
        return Optional.empty();
    }
}
