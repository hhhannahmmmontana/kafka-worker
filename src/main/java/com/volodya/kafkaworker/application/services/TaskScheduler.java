package com.volodya.kafkaworker.application.services;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

@Service
@Slf4j
public class TaskScheduler {

    private final ExecutorService executorService;
    private final TaskExecutionService taskExecutionService;
    private final TaskClaimService taskClaimService;
    private final LongAdder workersCounter = new LongAdder();
    private volatile boolean stopping = false;

    @Value("${application.worker.runners.maxAmount:4}")
    private int maxWorkersAmount;

    @Value("${application.worker.poll-delay-ms:5000}")
    private int pollDelayMs;

    public TaskScheduler(
        @Qualifier("taskExecutorService") ExecutorService executorService,
        TaskExecutionService taskExecutionService,
        TaskClaimService taskClaimService
    ) {
        this.executorService = executorService;
        this.taskExecutionService = taskExecutionService;
        this.taskClaimService = taskClaimService;
    }

    @Scheduled(fixedDelayString = "${application.worker.poll-delay-ms:5000}")
    public void processTask() {
        if (stopping || executorService.isShutdown()) {
            return;
        }

        var amount = workersCounter.sum();
        while (amount++ < maxWorkersAmount) {
            try {
                workersCounter.increment();
                executorService.execute(() -> {
                    try {
                        runWorker();
                    } finally {
                        workersCounter.decrement();
                    }
                });
            } catch (RejectedExecutionException ex) {
                log.warn("Executor service can't take any more workers");
                workersCounter.decrement();
                break;
            }
        }
    }

    private void runWorker() {
        try {
            while (!stopping && !Thread.currentThread().isInterrupted()) {
                var task = taskClaimService.claimNextTask();
                if (task.isPresent()) {
                    taskExecutionService.executeNextTask(task.get());
                } else {
                    Thread.sleep(pollDelayMs);
                }
            }
        } catch (InterruptedException ex) {
            log.warn("Worker thread interrupted", ex);
            Thread.currentThread().interrupt();
        } catch (Exception ex) {
            log.error("Error while executing task", ex);
        }
    }

    @PreDestroy
    public void shutdown() {
        stopping = true;
        executorService.shutdown();
        try {
            if (!executorService.awaitTermination(60, TimeUnit.SECONDS)) {
                executorService.shutdownNow();
                if (!executorService.awaitTermination(5, TimeUnit.SECONDS)) {
                    log.warn("Not all workers completed after termination");
                }
            }
        } catch (InterruptedException ex) {
            executorService.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
