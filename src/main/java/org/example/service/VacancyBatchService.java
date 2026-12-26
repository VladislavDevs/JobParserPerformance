package org.example.service;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import org.example.entity.Vacancy;
import org.example.metrics.ParserMetrics;
import org.example.repository.VacancyRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.concurrent.atomic.LongAdder;

@Service
public class VacancyBatchService {

    private static final Logger log = LoggerFactory.getLogger(VacancyBatchService.class);

    private final VacancyRepository repository;
    private final ParserMetrics metrics;
    private final Tracer tracer;
    private final LongAdder savedTotal = new LongAdder();

    public VacancyBatchService(VacancyRepository repository,
                               ParserMetrics metrics,
                               OpenTelemetry openTelemetry) {
        this.repository = repository;
        this.metrics = metrics;
        this.tracer = openTelemetry.getTracer("jobparser");
    }

    /**
     * Пакетное сохранение одной транзакцией (декларативный @Transactional).
     * Атомарность: при ошибке любого INSERT исключение пробрасывается → Spring,
     * откатывает всю транзакцию (rollback по RuntimeException по умолчанию).
     * Дубликаты пропускаются через existsByExternalId без INSERT/UPDATE.
     */
    @Transactional
    public void saveBatch(List<Vacancy> batch) {
        for (Vacancy v : batch) {
            Span span = tracer.spanBuilder("save.vacancy")
                    .setSpanKind(SpanKind.INTERNAL)
                    .setAttribute("vacancy.id", v.getExternalId())
                    .startSpan();

            long start = System.currentTimeMillis();
            try (Scope scope = span.makeCurrent()) {
                if (repository.existsByExternalId(v.getExternalId())) {
                    span.setAttribute("save.duplicate", true);
                    span.setStatus(StatusCode.OK);
                    continue;
                }

                repository.save(v);
                savedTotal.increment();
                metrics.recordSuccess(System.currentTimeMillis() - start, 1);
                span.setAttribute("save.result", "inserted");
                span.setStatus(StatusCode.OK);
                log.info("[SAVED] {} | {}", v.getTitle(), v.getCity());

            } catch (RuntimeException e) {
                span.recordException(e);
                span.setStatus(StatusCode.ERROR, e.getMessage());
                metrics.recordError(System.currentTimeMillis() - start);
                log.error("[SAVE] Ошибка сохранения externalId={}, батч будет откатан",
                        v.getExternalId(), e);
                throw e;   // → transaction rollback всего батча
            } finally {
                span.end();
            }
        }
    }

    /**
     * Одиночное сохранение (POST /api/parse).
     * Не помечено @Transactional: для одной вакансии транзакция уже
     * обеспечивается внутри SimpleJpaRepository.save(). Возвращает:
     *  - true — вакансия вставлена;
     *  - false — дубликат или ошибка (ошибка записана в metrics.recordError и лог).
     */
    public boolean saveSingle(Vacancy vacancy) {
        Span span = tracer.spanBuilder("save.vacancy")
                .setSpanKind(SpanKind.INTERNAL)
                .setAttribute("vacancy.id", vacancy.getExternalId())
                .startSpan();

        long start = System.currentTimeMillis();
        try (Scope scope = span.makeCurrent()) {
            if (repository.existsByExternalId(vacancy.getExternalId())) {
                span.setAttribute("save.duplicate", true);
                span.setStatus(StatusCode.OK);
                return false;
            }

            repository.save(vacancy);
            savedTotal.increment();
            metrics.recordSuccess(System.currentTimeMillis() - start, 1);
            span.setAttribute("save.result", "inserted");
            span.setStatus(StatusCode.OK);
            log.info("[SAVED] {} | {}", vacancy.getTitle(), vacancy.getCity());
            return true;

        } catch (RuntimeException e) {
            span.recordException(e);
            span.setStatus(StatusCode.ERROR, e.getMessage());
            metrics.recordError(System.currentTimeMillis() - start);
            log.error("[SAVE] Ошибка сохранения externalId={}", vacancy.getExternalId(), e);
            return false;
        } finally {
            span.end();
        }
    }

    public long getSavedTotal() {
        return savedTotal.sum();
    }
}