package com.volodya.kafkaworker.application.services;

import com.volodya.kafkaworker.application.entites.dto.TaskDto;
import com.volodya.kafkaworker.application.exceptions.TaskNotFoundException;
import com.volodya.kafkaworker.persistence.repositories.TaskEntityJpaRepository;
import lombok.RequiredArgsConstructor;
import jakarta.persistence.EntityManager;
import com.volodya.kafkaworker.persistence.entities.enums.TaskStatus;
import java.time.Instant;
import java.time.Duration;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class TaskQueryService {

    private final TaskEntityJpaRepository taskRepository;
    private final EntityManager entityManager;

    @Transactional(readOnly = true)
    public long countNewTasks() {
        return entityManager.createQuery("select count(t) from TaskEntity t where t.status = :status", Long.class)
            .setParameter("status", TaskStatus.NEW).getSingleResult();
    }

    @Transactional(readOnly = true)
    public long countExpiredLeases() {
        return entityManager.createQuery("""
                select count(t) from TaskEntity t
                where t.status = :status and (t.leaseUntil is null or t.leaseUntil < :now)
                """, Long.class)
            .setParameter("status", TaskStatus.IN_PROGRESS)
            .setParameter("now", Instant.now())
            .getSingleResult();
    }

    @Transactional(readOnly = true)
    public double oldestNewTaskAgeSeconds() {
        Instant oldest = entityManager.createQuery(
                "select min(t.readyAt) from TaskEntity t where t.status = :status", Instant.class)
            .setParameter("status", TaskStatus.NEW).getSingleResult();
        return oldest == null ? 0 : Math.max(0, Duration.between(oldest, Instant.now()).toMillis() / 1000.0);
    }

    @Transactional(readOnly = true)
    public TaskDto getTaskById(long id) {
        var taskEntity = taskRepository.findById(id)
            .orElseThrow(() -> new TaskNotFoundException(id));
        return new TaskDto(
            taskEntity.getId(),
            taskEntity.getEventId(),
            taskEntity.getName(),
            taskEntity.getDuration(),
            taskEntity.getStatus(),
            taskEntity.getProgress(),
            taskEntity.getResult(),
            taskEntity.getCreatedAt(),
            taskEntity.getStartedAt(),
            taskEntity.getFinishedAt()
        );
    }
}
