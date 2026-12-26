package org.example.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import jakarta.annotation.PreDestroy;
import org.example.entity.Vacancy;
import org.example.metrics.ParserMetrics;
import org.example.repository.VacancyRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;

import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

@Service
public class VacancyParserService {

    private static final Logger log = LoggerFactory.getLogger(VacancyParserService.class);
    private static final int QUEUE_CAPACITY = 10_000;
    private static final int DRAIN_BATCH = 100;

    private final WebClient trudvsemWebClient;
    private final VacancyRepository repository;
    private final ParserMetrics metrics;
    private final ObjectMapper objectMapper;
    private final Tracer tracer;

    private final BlockingQueue<Vacancy> vacancyQueue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
    private final Set<String> processedIds = ConcurrentHashMap.newKeySet();
    private final LongAdder savedTotal = new LongAdder();

    private final ThreadPoolTaskExecutor parserExecutor;

    public VacancyParserService(WebClient trudvsemWebClient,
                                VacancyRepository repository,
                                ParserMetrics metrics,
                                ObjectMapper objectMapper,
                                OpenTelemetry openTelemetry) {
        this.trudvsemWebClient = trudvsemWebClient;
        this.repository = repository;
        this.metrics = metrics;
        this.objectMapper = objectMapper;
        this.tracer = openTelemetry.getTracer("jobparser");

        this.parserExecutor = new ThreadPoolTaskExecutor();
        this.parserExecutor.setCorePoolSize(4);
        this.parserExecutor.setMaxPoolSize(8);
        this.parserExecutor.setQueueCapacity(1000);
        this.parserExecutor.setThreadNamePrefix("parser-");
        this.parserExecutor.setTaskDecorator(runnable -> Context.current().wrap(runnable));
        this.parserExecutor.initialize();

        startDaemonLogger();
    }

    @PreDestroy
    public void shutdown() {
        if (parserExecutor != null) {
            parserExecutor.shutdown();
        }
    }

    // Демон-поток для периодического логирования
    private void startDaemonLogger() {
        Thread daemon = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(10_000);
                    log.info("[DAEMON] В очереди: {}, уникальных ID: {}, сохранено: {}",
                            vacancyQueue.size(), processedIds.size(), savedTotal.sum());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        });
        daemon.setDaemon(true);
        daemon.start();
    }

    // Простой Thread/Runnable
    public void parseInSimpleThread(String vacancyId) {
        Runnable task = () -> log.info("[SIMPLE THREAD] Запуск для ID: {}", vacancyId);
        new Thread(task).start();
    }

    // ================= FETCH =================

    public void fetchAndQueueVacancies(int page, int size) {
        log.info("[FETCH] СТАРТ page={}, size={}", page, size);

        Span span = tracer.spanBuilder("fetch.vacancies")
                .setSpanKind(SpanKind.INTERNAL)
                .setAttribute("fetch.page", page)
                .setAttribute("fetch.size", size)
                .startSpan();

        long start = System.currentTimeMillis();

        try (Scope scope = span.makeCurrent()) {
            int offset = page * size;

            String rawJson = trudvsemWebClient.get()
                    .uri(uriBuilder -> uriBuilder
                            .path("/v1/vacancies")
                            .queryParam("limit", size)
                            .queryParam("offset", offset)
                            .build())
                    .retrieve()
                    .bodyToMono(String.class)
                    .doOnError(e -> log.error("[FETCH] WebClient error: {}", e.toString(), e))
                    .onErrorReturn("")
                    .block();

            if (rawJson == null || rawJson.isBlank()) {
                log.warn("[FETCH] Пустой ответ от API: page={}, size={}", page, size);
                metrics.recordError(System.currentTimeMillis() - start);
                span.setAttribute("fetch.result", "empty");
                span.setStatus(StatusCode.ERROR, "empty response from API");
                return;
            }

            JsonNode root = objectMapper.readTree(rawJson);

            JsonNode resultsNode = root.get("results");
            if (resultsNode == null || resultsNode.isNull()) {
                log.warn("[FETCH] Нет поля 'results'");
                metrics.recordError(System.currentTimeMillis() - start);
                span.setAttribute("fetch.result", "no_results");
                span.setStatus(StatusCode.ERROR, "no 'results' field");
                return;
            }

            JsonNode vacanciesNode = resultsNode.get("vacancies");
            if (vacanciesNode == null || !vacanciesNode.isArray() || vacanciesNode.isEmpty()) {
                log.info("[FETCH] Массив vacancies пуст или отсутствует");
                span.setAttribute("fetch.queued", 0);
                span.setStatus(StatusCode.OK);
                return;
            }

            int queued = 0;

            for (JsonNode wrapper : vacanciesNode) {
                JsonNode v = wrapper.get("vacancy");
                if (v == null) continue;

                String id = v.path("id").asText("");
                if (id.isEmpty() || !processedIds.add(id)) continue;

                Span parseSpan = tracer.spanBuilder("parse.vacancy")
                        .setSpanKind(SpanKind.INTERNAL)
                        .setAttribute("vacancy.id", id)
                        .startSpan();

                try (Scope parseScope = parseSpan.makeCurrent()) {
                    Vacancy vacancy = mapToEntity(v, id);

                    if (vacancyQueue.offer(vacancy)) {
                        queued++;
                    } else {
                        processedIds.remove(id);
                        parseSpan.setAttribute("queue.rejected", true);
                        log.warn("[FETCH] Очередь переполнена, externalId={} пропущен", id);
                    }
                    parseSpan.setStatus(StatusCode.OK);

                } catch (Exception parseEx) {
                    parseSpan.recordException(parseEx);
                    parseSpan.setStatus(StatusCode.ERROR, parseEx.getMessage());
                    processedIds.remove(id);
                    log.error("[FETCH] Ошибка парсинга vacancy.id={}", id, parseEx);
                } finally {
                    parseSpan.end();
                }
            }

            log.info("[FETCH] Страница {}: в очередь добавлено {}", page, queued);
            span.setAttribute("fetch.queued", queued);
            span.setStatus(StatusCode.OK);

        } catch (Exception e) {
            log.error("[FETCH] Ошибка при получении списка", e);
            metrics.recordError(System.currentTimeMillis() - start);
            span.recordException(e);
            span.setStatus(StatusCode.ERROR, e.getMessage());
        } finally {
            span.end();
        }
    }

    // ================= PARSE ONE =================

    public void parseOneVacancy(String companyCode, String vacancyId) {
        log.info("[PARSE ONE] СТАРТ company={}, vacancy={}", companyCode, vacancyId);

        Span span = tracer.spanBuilder("parse.vacancy")
                .setSpanKind(SpanKind.INTERNAL)
                .setAttribute("vacancy.id", vacancyId)
                .setAttribute("company.code", companyCode)
                .startSpan();

        long start = System.currentTimeMillis();

        try (Scope scope = span.makeCurrent()) {
            String rawJson = trudvsemWebClient.get()
                    .uri(uriBuilder -> uriBuilder
                            .path("/v1/vacancies/vacancy/{vacancyId}")
                            .build(vacancyId))
                    .retrieve()
                    .bodyToMono(String.class)
                    .doOnError(e -> log.error("[PARSE ONE] WebClient error: {}", e.toString(), e))
                    .onErrorReturn("")
                    .block();

            if (rawJson == null || rawJson.isBlank()) {
                log.warn("[PARSE ONE] Пустой ответ от API: company={}, vacancy={}",
                        companyCode, vacancyId);
                metrics.recordError(System.currentTimeMillis() - start);
                span.setAttribute("parse.result", "empty");
                span.setStatus(StatusCode.ERROR, "empty response from API");
                return;
            }

            JsonNode root = objectMapper.readTree(rawJson);

            JsonNode resultsNode = root.get("results");
            if (resultsNode == null || resultsNode.isNull()) {
                log.warn("[PARSE ONE] Нет поля 'results'");
                metrics.recordError(System.currentTimeMillis() - start);
                span.setAttribute("parse.result", "no_results");
                span.setStatus(StatusCode.ERROR, "no 'results' field");
                return;
            }

            JsonNode v = resultsNode.get("vacancy");
            if (v == null || v.isNull()) {
                log.warn("[PARSE ONE] Нет поля 'vacancy'");
                metrics.recordError(System.currentTimeMillis() - start);
                span.setAttribute("parse.result", "no_vacancy");
                span.setStatus(StatusCode.ERROR, "no 'vacancy' field");
                return;
            }

            String id = v.path("id").asText("");
            if (id.isEmpty()) {
                id = vacancyId;
            }

            processedIds.add(id);

            if (repository.existsByExternalId(id)) {
                log.info("[PARSE ONE] Уже есть в БД: {}", id);
                span.setAttribute("save.duplicate", true);
                span.setStatus(StatusCode.OK);
                return;
            }

            Vacancy vacancy = mapToEntity(v, id);
            repository.save(vacancy);
            savedTotal.increment();
            metrics.recordSuccess(System.currentTimeMillis() - start, 1);
            log.info("[PARSE ONE] Сохранено: {} | {}", vacancy.getTitle(), vacancy.getCity());
            span.setAttribute("save.result", "inserted");
            span.setStatus(StatusCode.OK);

        } catch (Exception e) {
            log.error("[PARSE ONE] Ошибка разбора: company={}, vacancy={}",
                    companyCode, vacancyId, e);
            metrics.recordError(System.currentTimeMillis() - start);
            span.recordException(e);
            span.setStatus(StatusCode.ERROR, e.getMessage());
        } finally {
            span.end();
        }
    }

    // ================= MAPPING =================

    private Vacancy mapToEntity(JsonNode v, String id) {
        Vacancy vacancy = new Vacancy();
        vacancy.setExternalId(id);
        vacancy.setTitle(truncate(v.path("job-name").asText(""), 500));
        vacancy.setCompany(truncate(v.path("company").path("name").asText(""), 300));
        vacancy.setSalary(formatSalary(v.get("salary")));
        vacancy.setCity(truncate(v.path("region").path("name").asText(""), 200));
        vacancy.setDatePosted(v.path("creation-date").asText(""));
        vacancy.setRequirements(truncate(v.path("requirements").asText(""), 2000));
        return vacancy;
    }

    private static String formatSalary(JsonNode salaryNode) {
        if (salaryNode == null || salaryNode.isNull()) return "не указана";
        if (salaryNode.isTextual()) return salaryNode.asText();
        if (!salaryNode.isObject()) return "не указана";

        String from = salaryNode.path("from").asText("");
        String to = salaryNode.path("to").asText("");
        String currency = salaryNode.path("currency").asText("RUR");

        if (from.isEmpty() && to.isEmpty()) return "не указана";

        StringBuilder sb = new StringBuilder(32);
        if (!from.isEmpty() && !to.isEmpty()) {
            sb.append(from).append(" – ").append(to).append(' ').append(currency);
        } else if (!from.isEmpty()) {
            sb.append("от ").append(from).append(' ').append(currency);
        } else {
            sb.append("до ").append(to).append(' ').append(currency);
        }
        return sb.toString();
    }

    private static String truncate(String s, int max) {
        if (s == null) return "";
        return s.length() <= max ? s : s.substring(0, max);
    }

    // ================= DRAIN + SAVE =================

    @Scheduled(fixedDelay = 15_000)
    public void scheduledDrainQueue() {
        if (vacancyQueue.isEmpty()) return;
        log.info("[SCHEDULED] Забираем из очереди, размер: {}", vacancyQueue.size());

        int drained = 0;
        while (drained < DRAIN_BATCH) {
            Vacancy v = vacancyQueue.poll();
            if (v == null) break;
            drained++;
            parserExecutor.execute(() -> saveVacancy(v));
        }
        log.info("[SCHEDULED] Отправлено на сохранение: {}", drained);
    }

    private void saveVacancy(Vacancy v) {
        Span span = tracer.spanBuilder("save.vacancy")
                .setSpanKind(SpanKind.INTERNAL)
                .setAttribute("vacancy.id", v.getExternalId())
                .startSpan();

        long start = System.currentTimeMillis();

        try (Scope scope = span.makeCurrent()) {
            if (repository.existsByExternalId(v.getExternalId())) {
                span.setAttribute("save.duplicate", true);
                span.setStatus(StatusCode.OK);
                log.debug("[SAVE] Уже есть в БД: {}", v.getExternalId());
                return;
            }

            repository.save(v);
            savedTotal.increment();
            metrics.recordSuccess(System.currentTimeMillis() - start, 1);
            log.info("[SAVED] {} | {}", v.getTitle(), v.getCity());

            span.setAttribute("save.result", "inserted");
            span.setStatus(StatusCode.OK);

        } catch (Exception e) {
            span.recordException(e);
            span.setStatus(StatusCode.ERROR, e.getMessage());
            metrics.recordError(System.currentTimeMillis() - start);
            log.error("[SAVE] Ошибка сохранения externalId={}", v.getExternalId(), e);
        } finally {
            span.end();
        }
    }

    public long getSavedTotal() {
        return savedTotal.sum();
    }
}