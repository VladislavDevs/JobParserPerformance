package org.example.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class ParserMetrics {

    private final Timer parseTimer;
    private final Counter successCounter;
    private final Counter errorCounter;
    private final Counter savedRecordsCounter;

    public ParserMetrics(MeterRegistry registry) {
        this.parseTimer = Timer.builder("jobparser.parse.duration")
                .description("Время выполнения парсинга одной вакансии")
                .tag("service", "jobparser")
                .publishPercentileHistogram()            // ← обязательно для histogram_quantile
                .publishPercentiles(0.5, 0.95, 0.99)     // дополнительные сводные
                .register(registry);

        this.successCounter = Counter.builder("jobparser.parse.success")
                .description("Количество успешных парсингов")
                .tag("service", "jobparser")
                .register(registry);

        this.errorCounter = Counter.builder("jobparser.parse.error")
                .description("Количество ошибочных парсингов")
                .tag("service", "jobparser")
                .register(registry);

        this.savedRecordsCounter = Counter.builder("jobparser.records.saved")
                .description("Количество записей, попавших в БД")
                .tag("service", "jobparser")
                .register(registry);
    }

    public void recordSuccess(long durationMs, int savedCount) {
        parseTimer.record(Duration.ofMillis(durationMs));
        successCounter.increment();
        if (savedCount > 0) savedRecordsCounter.increment(savedCount);
    }

    public void recordError(long durationMs) {
        parseTimer.record(Duration.ofMillis(durationMs));
        errorCounter.increment();
    }
}