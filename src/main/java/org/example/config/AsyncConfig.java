package org.example.config;

import io.opentelemetry.context.Context;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.TaskDecorator;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

@Configuration
@EnableScheduling
public class AsyncConfig {

    @Bean
    public TaskDecorator otelContextTaskDecorator() {
        return runnable -> {
            Context context = Context.current();
            return context.wrap(runnable);   // пробрасываем trace_id/span_id в пул
        };
    }

    @Bean(name = "parserExecutor")
    public ThreadPoolTaskExecutor parserExecutor(TaskDecorator decorator) {
        ThreadPoolTaskExecutor exec = new ThreadPoolTaskExecutor();
        exec.setCorePoolSize(4);
        exec.setMaxPoolSize(8);
        exec.setQueueCapacity(1000);
        exec.setThreadNamePrefix("parser-");
        exec.setTaskDecorator(decorator);
        exec.initialize();
        return exec;
    }
}