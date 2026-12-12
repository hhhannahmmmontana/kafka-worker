package com.volodya.kafkaworker.application.configuration;

import io.micrometer.core.instrument.Gauge;
import com.volodya.kafkaworker.application.metrics.TaskMetrics;
import com.volodya.kafkaworker.application.services.TaskQueryService;
import jakarta.persistence.OptimisticLockException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.retry.RetryCallback;
import org.springframework.retry.RetryContext;
import org.springframework.retry.RetryListener;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.apache.commons.lang3.NotImplementedException;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;

@Configuration
public class MetricsConfig {

    @Bean
    public RetryListener taskConflictListener(TaskMetrics metrics) {
        return new RetryListener() {
            @Override
            public <T, E extends Throwable> void onError(
                RetryContext context, RetryCallback<T, E> callback, Throwable throwable
            ) {
                if (throwable instanceof OptimisticLockingFailureException
                    || throwable instanceof OptimisticLockException) {
                    metrics.recordConflict();
                }
            }
        };
    }

    @Bean
    public MeterBinder taskQueueMetrics(TaskQueryService queries) {
        return registry -> {
            Gauge.builder("task.lease.expired", queries, TaskQueryService::countExpiredLeases)
                .description("IN_PROGRESS tasks with expired or missing leases").register(registry);
            Gauge.builder("task.queue.new", queries, TaskQueryService::countNewTasks)
                .description("Current number of NEW tasks").register(registry);
            Gauge.builder("task.queue.oldest.age", queries, TaskQueryService::oldestNewTaskAgeSeconds)
                .baseUnit("seconds")
                .description("Longest wait since entering NEW for the current attempt; zero for an empty queue")
                .register(registry);
        };
    }

    @Bean
    public MeterBinder workerPoolMetrics(
        @Qualifier("taskExecutorService") ExecutorService taskExecutor
    ) {
        if (taskExecutor instanceof ThreadPoolExecutor threadPoolExecutor) {
            return registry -> {
                Gauge.builder(
                        "task.worker.active",
                        threadPoolExecutor,
                        ThreadPoolExecutor::getActiveCount
                    ).description("Active worker loops")
                    .register(registry);

                Gauge.builder(
                        "task.worker.capacity",
                        threadPoolExecutor,
                        ThreadPoolExecutor::getMaximumPoolSize
                    ).description("Configured worker capacity")
                    .register(registry);
            };
        } else {
            throw new NotImplementedException("Behaviour of non thread pool task executor service is not implemented");
        }
    }
}
