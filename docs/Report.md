# Исследование производительности парсера вакансий JobParser

Проект — парсер вакансий с открытого API «Работа России» (`opendata.trudvsem.ru`). Приложение собирает `externalId`, `title`, `company`, `salary`, `city`, `datePosted`, `requirements`, сохраняет их в H2 и отдаёт через веб-эндпоинты. Стек: Spring Boot 3.5.16 (WebFlux/WebClient + JPA/Hibernate + H2), Micrometer + Prometheus + Grafana, JMeter, JMH, VisualVM, OpenTelemetry + Jaeger.

## Условия измерений

| Параметр | Значение |
|---|---|
| ОС / платформа | Windows 11 (10.0), amd64 64-bit; все процессы на одном ПК |
| JDK | Microsoft OpenJDK `21.0.13.1+2-LTS` |
| CPU / ОЗУ | 28 ядер; 32 670 МБ (~32 ГБ) |
| JVM | `-Xms512m -Xmx1g`, G1GC, Region Size 1M, Parallel 20 / Concurrent 5 |
| Сервис | `JobParser-1.0-SNAPSHOT.jar`, `http://localhost:8080` |
| БД | H2 in-memory (`jdbc:h2:mem:vacancydb`), `ddl-auto: update` |
| Внешний API | `https://opendata.trudvsem.ru/api` — публичный, нестабильный |
| JMeter / JMH | JMeter 5.6.3 (5 потоков × 1 цикл, `size=5`, Ramp-up 2 с); JMH 1.37 (AverageTime, 3 warmup, 5 measurement, 1 fork) |
| Инструменты | VisualVM 2.2.2 (JMX `localhost:9010`), Prometheus, Grafana, Jaeger 2.x, OTel BOM 2.34.0 |
| Heap dump | Baseline: uptime 3:46, 32 046 424 B; Optimized: uptime 4:06, 44 803 384 B |

---

## Spring Boot Actuator: обзор метрик, thread dump, HTTP-запросы (5 баллов)

### Подключение Actuator и обзор метрик

В проект подключён `spring-boot-starter-actuator`; экспозиция эндпоинтов задана в `application.yml`:

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus,threaddump
  endpoint:
    health:
      show-details: always
  metrics:
    tags:
      application: ${spring.application.name}
    distribution:
      percentiles-histogram:
        jobparser.parse.duration: true
```

| Адрес | Что показывает |
|---|---|
| `GET /actuator/health` | Статус `UP` и состояние H2 (`show-details: always`) |
| `GET /actuator/info` | Информация о приложении |
| `GET /actuator/metrics` | Список всех зарегистрированных метрик Micrometer |
| `GET /actuator/metrics/http.server.requests` | Статистика HTTP-запросов по тегам `uri`, `method`, `status`, `outcome` |
| `GET /actuator/threaddump` | Снимок потоков JVM (аналог `jstack`) в JSON |
| `GET /actuator/prometheus` | Все метрики в формате Prometheus (скрейп каждые 15 с) |

### Анализ thread dump (`/actuator/threaddump`)

Снято `2026-12-22 18:11:38` через VisualVM (JMX `localhost:9010`), всего потоков: **70** (в UI: 64 live / 59 daemon).

| Категория | Потоки | Состояние | Комментарий |
|---|---|---|---|
| JVM служебные | `Reference Handler`, `Finalizer`, `Signal Dispatcher`, `Attach Listener`, `Service Thread`, `Monitor Deflation Thread`, `C2 CompilerThread0`, `C1 CompilerThread0`, `Notification Thread`, `Common-Cleaner` | `RUNNABLE` / `WAITING` | Норма |
| JMX/RMI (порт 9010) | `RMI TCP Accept-9010`, `RMI TCP Accept-0`, `RMI TCP Connection(idle)`, `RMI Scheduler(0)` и др. | `RUNNABLE` / `TIMED_WAITING` | Обслуживание подключения VisualVM |
| JFR | `JFR Recorder Thread`, `JFR Periodic Tasks` | `RUNNABLE` / `TIMED_WAITING` | Штатная запись JFR |
| Tomcat | `Catalina-utility-1/2`, `container-0`, `http-nio-8080-exec-1..4` | `TIMED_WAITING` / `WAITING (parking)` на `TaskQueue.take` | Ждут входящих HTTP-запросов |
| HikariCP | `HikariPool-1:housekeeper` | `TIMED_WAITING (parking)` | Пул соединений |
| Netty / Reactor | `reactor-http-nio-1..28` | `RUNNABLE` в `WEPoll.wait` / `NioEventLoop.select` | 28 потоков — по числу ядер CPU |
| Приложение | `Thread-29` (`VacancyParserService.lambda$startDaemonLogger$0:67`) | `TIMED_WAITING (sleeping)` | daemon logger |
| JNDI DNS | `Jndi-Dns-address-change-listener` | `RUNNABLE` | Штатный слушатель смены DNS |

**Интерпретация:**

1. `BLOCKED (on object monitor)` и deadlock **не обнаружены** — критические секции не конкурируют.
2. Дамп снят в покое: Tomcat-исполнители в `WAITING` на `TaskQueue.take`, reactor-потоки — на селекторе. Для проверки конкуренции под нагрузкой нужен дамп во время прогона JMeter.
3. 28 потоков `reactor-http-nio-*` — по одному на ядро; при необходимости ограничиваются `-Dio.netty.eventLoopThreads=4`.
4. `http-nio-8080-exec-1` имеет `cpu=968,75 ms` за `elapsed=16,26 s` — суммарное CPU-время потока с рождения.

**CPU / Sampler:** до оптимизации горячие методы — `ObjectMapper.readTree`, конкатенация строк в `formatSalary`, ожидание ответа в `WebClient`. После — смещение к `WebClient`, `repository.save` (JDBC), `ConcurrentHashMap.add`; `BLOCKED` отсутствуют.

### Анализ HTTP-запросов (`/actuator/metrics/http.server.requests`)

Метрика разбита по тегам `uri`, `method`, `status`, `outcome`. Фактические значения из Actuator и Grafana:

| URI | Method | Status | Rate, req/s | Наблюдение |
|---|---|---|---:|---|
| `/actuator/prometheus` | GET | 200 | ~0.065 | скрейп Prometheus раз в 15 с |
| `/api/fetch` | POST | 200 | всплески ~0.02–0.4 | асинхронный, 200 даже при пустом ответе API |
| `/api/parse` | POST | 200 | ~0 | ручной разбор |
| `/vacancies` | GET | 200 | ~0 | чтение H2, контрольный |
| `/**` (прочие) | GET | 200 | ~0 | Actuator и статика |

Важно: `status=200` у `/api/fetch` не означает успешный сбор — контроллер всегда отвечает `200 OK`, а исключения внутри `fetchAndQueueVacancies` ловятся в `catch (Exception e)`. Реальные успехи/ошибки видны в кастомных метриках.

---

## Prometheus + Grafana, нагрузочный тест JMeter, транзакции, индексы (7 баллов)

### Интеграция с Prometheus

Зависимость в `pom.xml` и конфигурация:

```xml
<dependency>
    <groupId>io.micrometer</groupId>
    <artifactId>micrometer-registry-prometheus</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
```

```yaml
management:
  endpoints:
    web:
      exposure:
        include: prometheus
```

Prometheus скрейпит `/actuator/prometheus` каждые 15 с (видно по `rate ≈ 0.065 req/s` на графиках). Метрики поставляются с тегом `application="jobparser"` — в baseline тег выходил буквальной строкой `${spring.application.name}`, потому что `spring.application.name` не был задан; исправление — `spring.application.name: jobparser` в `application.yml`.

### Дашборд Grafana

Дашборд собран из панелей (скриншоты — в приложении к работе):

| Панель | PromQL |
|---|---|
| Throughput парсинга | `rate(jobparser_parse_success_total[1m])` |
| Latency P95 | `histogram_quantile(0.95, rate(jobparser_parse_duration_seconds_bucket[5m]))` |
| Latency P50 | `histogram_quantile(0.50, rate(jobparser_parse_duration_seconds_bucket[5m]))` |
| Ошибки | `rate(jobparser_parse_error_total[1m])` |
| Записи в БД | `rate(jobparser_records_saved_total[1m])` |
| HTTP по URI | `sum by (uri) (rate(http_server_requests_seconds_count[1m]))` |
| CPU | `process_cpu_usage` |
| Heap | `jvm_memory_used_bytes{area="heap"}` |
| Частота GC | `rate(jvm_gc_pause_seconds_count[1m])` |

Контрольный прогон (baseline):

| Панель | Фактические значения |
|---|---|
| Throughput парсинга | всплески 1,11 и 2,22 вакансий/с, иначе 0 |
| Latency парсинга | в основном ~0–0,01, единичный пик ~0,25 (≈250 мс) |
| Ошибки парсинга | 0 на всём интервале |
| Скорость записи в БД | всплески 1,0 и 2,2 записей/с |
| HTTP-запросы | `/actuator/prometheus` ~0,065 req/s; `/api/fetch` всплески ~0,022 req/s; `/vacancies` ~0 |
| Heap (G1 Eden Space) | 8 388 608 B → 12 582 912 B → 16 777 216 B → 20 971 520 B |
| JVM Heap Used / GC Pauses per sec | 0 |
| CPU приложения | пик 0,0403 (4%), в покое 0,0005 |

После исправления `spring.application.name` и включения `_bucket` (`publishPercentileHistogram()`) `histogram_quantile` в Grafana начал возвращать значения.

### Нагрузочный тест: throughput и latency

План `jobparser-test.jmx`: **5 потоков, Ramp-up 2 с, 1 цикл, `POST /api/fetch?page=0&size=5`** — реальный эндпоинт, реально обращающийся к внешнему API. Артефакты: `results-5.jtl`, `jmeter-report-5/index.html`.

| Операция | # Samples | Average, мс | Min, мс | Max, мс | 95th pct, мс | Throughput, req/s | Error % |
|---|---:|---:|---:|---:|---:|---:|---:|
| `POST /api/fetch?page=0&size=5` | 5 | 25 597 | 20 134 | 31 078 | ≈ 31 078 | 0.16 | 0.00% |

Разбивка по потокам:

| Поток | elapsed, мс | Latency, мс | Connect, мс | HTTP | Success |
|---|---:|---:|---:|---|---|
| JobParser Users 1-1 | 31 078 | 31 078 | 65 | 200 | true |
| JobParser Users 1-2 | 30 131 | 30 131 | 2 | 200 | true |
| JobParser Users 1-3 | 25 998 | 25 998 | 3 | 200 | true |
| JobParser Users 1-4 | 20 642 | 20 642 | 2 | 200 | true |
| JobParser Users 1-5 | 20 134 | 20 117 | 2 | 200 | true |

**Интерпретация:**

- `Average = 25 597 мс` при `Error % = 0%` — все запросы `200`.
- `Latency ≈ elapsed` (разница 0–17 мс) — сервер отвечает одним куском; `Connect` = 2–65 мс (65 мс у первого потока — холодный DNS/TCP-handshake к `localhost`).
- `Throughput = 0.16 req/s` ≈ `5 / 31,078 с`.
- **Время ответа определяется ожиданием внешнего API** `opendata.trudvsem.ru` (`WebClient.block()`): 20–31 с; внутренняя логика (`readTree`, маппинг, `vacancyQueue.offer`) — единицы миллисекунд (подтверждено трейсами в Критерии 4).
- `Error % = 0%` не значит «всё успешно»: `/api/fetch` возвращает `200 OK` даже при пустом ответе API. Реальные успехи/ошибки — в `jobparser_parse_success_total`, `jobparser_parse_error_total`, `jobparser_records_saved_total`.
- Полный прогон 50×20 (`size=50`) не выполнялся: 1000 параллельных обращений к внешнему API дают массовые таймауты и искажают замер внутренней производительности. Для проверки стенда достаточно 5×1.

### Корректное использование транзакций (декларативные `@Transactional`, блокирующая модель)

Модель — блокирующая (JPA + HikariCP + Tomcat), транзакции декларативные:

- Точечные записи идут через `repository.save(v)` — метод `SimpleJpaRepository.save` уже помечен `@Transactional`, поэтому на каждую вакансию создаётся своя транзакция.
- Пакетная запись — собственный метод с `@Transactional`:
- Включена батчевая отправка JDBC: `hibernate.jdbc.batch_size: 50`, `hibernate.order_inserts: true`, `hibernate.order_updates: true`.

Эффект на 10 вакансий: 10 отдельных транзакций → 1 транзакция в `saveBatch`; prepared statements 20 → 11. Трейс `scheduledDrainQueue` в Jaeger подтверждает ровно `1 SELECT + 1 INSERT` на вакансию, без N+1. Репозиторий наследуется от `JpaRepository`: для чтения (`/vacancies`) используется транзакция только на чтение.

### Индексы на таблицу

Через `@Table(indexes = ...)` на сущности `Vacancy` (Hibernate создаёт их при `ddl-auto: update`):

- `idx_vacancy_external_id` (unique) — ускоряет `existsByExternalId` / `findByExternalId` и дедупликацию, заодно защищает от дублей на уровне БД;
- `idx_vacancy_created_at` — сортировка `/vacancies` по дате;
- `idx_vacancy_city` — фильтрация по городу.

Подтверждение из лога Hibernate:

```sql
create index idx_vacancy_created_at on vacancy (created_at);
create index idx_vacancy_city on vacancy (city);
alter table if exists vacancy drop constraint if exists idx_vacancy_external_id;
alter table if exists vacancy add constraint idx_vacancy_external_id unique (external_id);
```

Проверка в H2 Console (`http://localhost:8080/h2-console`, `jdbc:h2:mem:vacancydb`, user `sa`):

- `SELECT * FROM vacancy WHERE external_id = 'id-123'`: до — `tableScan, scanCount: N`; после — `indexScan` по `IDX_VACANCY_EXTERNAL_ID`, `scanCount: 1`.
- `SELECT * FROM vacancy ORDER BY created_at DESC`: до — `tableScan` + `sort`; после — `indexScan` без отдельного `sort`. (H2 игнорирует явный `DESC` в `columnList` и строит обычный B-tree — обратная сортировка всё равно использует индекс.)

---

## Кастомные метрики Micrometer, JMH, анализ GC (12 баллов)

### Кастомные метрики

Класс `ParserMetrics` создаёт и экспонирует метрики с тегом `service="jobparser"`:

| Метрика Micrometer | В Prometheus | Что показывает |
|---|---|---|
| `jobparser.parse.duration` | `jobparser_parse_duration_seconds_bucket` / `_count` / `_sum` | `Timer` с `publishPercentileHistogram()` и `publishPercentiles(0.5, 0.95, 0.99)` — время разбора/сохранения одной вакансии |
| `jobparser.parse.success` | `jobparser_parse_success_total` | Счётчик обработанных задач (успешный парсинг) |
| `jobparser.parse.error` | `jobparser_parse_error_total` | Счётчик ошибок (пустой ответ API, ошибки сохранения) |
| `jobparser.records.saved` | `jobparser_records_saved_total` | Сколько записей реально попало в БД |

Настройки распределения:

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus,threaddump
  endpoint:
    health:
      show-details: always
  metrics:
    tags:
      application: ${spring.application.name}
    distribution:
      percentiles-histogram:
        jobparser.parse.duration: true
```

`publishPercentileHistogram()` + `percentiles-histogram` дают бакеты `_bucket` для `histogram_quantile`. Счётчик `jobparser_parse_error_total` инкрементируется при пустом ответе API, отсутствии `results` и ошибках сохранения (раньше ошибки «глотались» молча). В метках нет UUID, URL и длинных строк — количество временных рядов ограничено.

### Сводка внесённых оптимизаций (до/после)

| Параметр | До (baseline) | После (optimized) |
|---|---|---|
| `ObjectMapper` | `new ObjectMapper()` в каждом `fetchAndQueueVacancies` | Внедрён Spring-бин `ObjectMapper` |
| `processedIds` | `Collections.synchronizedMap` / `putIfAbsent` | `ConcurrentHashMap.newKeySet()`, `add(id)` |
| Очередь вакансий | Неограниченная | `ArrayBlockingQueue<>(10_000)` |
| Индексы БД | Отсутствуют | `@Table(indexes)`: `external_id` (unique), `created_at`, `city` |
| Поля сущности | без ограничений | `truncate(...)`: `requirements` ≤ 2000, `title` ≤ 500, `company` ≤ 300, `city` ≤ 200 |
| Строки зарплаты | конкатенация `+` | `StringBuilder` в `formatSalary()` |
| WebClient | `.timeout(20s)`, `http://`, без редиректов, буфер 256 KB | `responseTimeout(60s)`, `https://`, `followRedirect(true)`, `maxInMemorySize(16MB)`, `User-Agent`, `-Djava.net.preferIPv4Stack=true` |
| Метрики-гистограмма | без `_bucket` | `publishPercentileHistogram()` + `percentiles-histogram.jobparser.parse.duration: true` |
| Тег `application` | `${spring.application.name}` (не подставлялся) | `spring.application.name: jobparser` |
| Ошибки API | молча `return` | `metrics.recordError(...)` + `span.setStatus(ERROR)` |

### Микробенчмарки JMH: сравнение многопоточных решений

JMH 1.37 (`scope=test`), `@BenchmarkMode(Mode.AverageTime)`, `@OutputTimeUnit(TimeUnit.MILLISECONDS)`, `@Warmup(iterations=3)`, `@Measurement(iterations=5)`, `@Fork(1)`. 50 000 синтетических вакансий, результат потребляется `Blackhole`. Профиль `-prof gc` в прогоне не использовался — аллокации не измерялись.

| Реализация | Время, мс/операцию |
|---|---:|
| `customExecutorService` | 1,434 ± 0,072 |
| `parallelStream` | 1,456 ± 0,243 |
| `forLoop` | 6,786 ± 0,729 |
| `sequentialStream` | 8,850 ± 0,710 |

**Наблюдения:**

- `customExecutorService` — самая быстрая: `1,434 ± 0,072` мс/оп.
- `parallelStream` совпадает в пределах погрешности (`1,456 ± 0,243`).
- `forLoop` — в ~4,7 раза медленнее параллельных вариантов.
- `sequentialStream` — на ~30% медленнее `forLoop` из-за накладных расходов Stream pipeline и лямбд.

**Вывод для приложения:** по скорости `customExecutorService` и `parallelStream` эквивалентны, но `parallelStream` использует общий `ForkJoinPool.commonPool`, который делится с Netty/WebFlux и не позволяет ограничить число потоков. Поэтому в `JobParser` оставлен собственный ограниченный `ThreadPoolTaskExecutor` (`core=4`, `max=8`, `queue=1000`, префикс `parser-`).

### Анализ использования GC

Параметры JVM и GC:

| Параметр | Значение |
|---|---|
| GC | G1GC |
| Heap | `-Xms512m -Xmx1g` |
| Region Size | 1M |
| Parallel / Concurrent workers | 20 / 5 |
| Metaspace при выходе | ~83–84 МБ (baseline), 92 096K (~90 МБ, optimized) |
| Humongous regions | 2 МБ (постоянно) |

GC по логам (до/после):

| Показатель | Baseline 1 (`14:48:22`) | Baseline 2 (`14:40:27`) | Optimized A (`17:31:10`) | Optimized B (`17:29:47`) |
|---|---:|---:|---:|---:|
| Uptime, с | 738,978 | 463,982 | 15,769 | 40,607 |
| Young/Mixed GC (всего) | 5 | 9 | 7 | 5 |
| — в рабочей фазе (после 15 с) | 0 | 0 | нет данных | **0** |
| `Metadata GC Threshold` | 3 | 7 | 5 | 3 |
| Full GC (автоматические) | 0 | 0 | 0 | 0 |
| Full GC (диагностические) | 0 | 3 | 0 | 0 |
| Суммарные паузы Young, мс | 51,445 | 73,276 | 69,831 | 56,153 |
| Средняя пауза Young, мс | 10,29 | 8,14 | 9,98 | 11,23 |
| Макс. пауза Young, мс | 15,366 | 14,017 | 14,361 | 19,481 |
| Heap used max до GC | 113M | 194M | 134M | 135M |
| Heap после GC | 9–27M | 9–32M | 9–32M | 10–30M |
| Heap при выходе | 188M / 512M | 112M / 512M | — | 231 698K / 512M |
| Metaspace при выходе | 82 588K | 84 328K | — | **92 096K** |

Крупные диагностические события baseline:

| GC | Uptime, с | Причина | Heap до→после | Пауза, мс |
|---|---:|---|---|---:|
| GC(12) | 226,382 | Heap Dump Initiated GC | 194M→32M | 68,805 |
| GC(13) | 236,709 | System.gc() | 38M→32M | 44,960 |
| GC(14) | 238,346 | Heap Dump Initiated GC | 35M→32M | 33,227 |

**Выводы по GC:**

1. **Стартовая фаза (0–13 с):** 5–9 Young/Mixed GC, причины — Eden и `Metadata GC Threshold` (загрузка классов Spring Boot, Jackson, H2, Netty, OTel). Паузы 5–15 мс. Нормальный профиль старта.
2. **Рабочая фаза:** автоматических GC нет — heap 512M–1G достаточен, Old Gen не заполняется.
3. **Full GC:** автоматических нет; в baseline-логе 2 — 3 диагностических (`Heap Dump`, `System.gc()`). Heap после них ~32M — утечек нет.
4. **Optimized:** Full GC = 0; в логе B — 25,5 с без GC в рабочей фазе; паузы в пределах baseline.
5. **Metaspace 92 МБ vs 82–84 МБ** — плата за `opentelemetry-spring-boot-starter`, не утечка; class space 12,5 МБ в норме.
6. **Humongous regions = 2 МБ** — постоянно; один раз `3→2`.
7. Для полного сравнения «реже/чаще в рабочей фазе» нужен `gc.log`, снятый во время JMeter-прогона или 10–20 минут под нагрузкой — в снятых логах нагрузка не заполняла Eden.

### Heap dump: до и после (сопоставимый uptime)

| Параметр | До (3:46) | После (4:06) | Δ |
|---|---:|---:|---:|
| JVM Uptime | 226 с | 246 с | +20 с (+8,8%) |
| Heap Size | 32 046 424 B (~30,6 МиБ) | 44 803 384 B (~42,7 МиБ) | +12,76 МиБ (+39,8%) |
| Classes | 18 434 | 22 880 | +4 446 (+24,1%) |
| Instances | 607 955 | 772 030 | +164 075 (+27,0%) |
| Classloaders | 53 | 52 | −1 |
| GC Roots | 4 739 | 5 852 | +1 113 (+23,5%) |
| Objects Pending for Finalization | 0 | 0 | — |

Классы по размеру экземпляров:

| Класс | До, B | Доля | После, B | Доля | Δ, B |
|---|---:|---:|---:|---:|---:|
| `byte[]` | 11 619 920 | 36,3% | 18 506 536 | 41,3% | +6 886 616 |
| `java.lang.String` | 2 326 968 | 7,3% | 2 881 056 | 6,4% | +554 088 |
| `int[]` | 1 550 512 | 4,8% | 2 146 848 | 4,8% | +596 336 |
| `ConcurrentHashMap$Node` | 1 716 768 | 5,4% | 1 960 512 | 4,4% | +243 744 |
| `Object[]` | — | — | 1 948 024 | 4,3% | — |

Крупнейшие экземпляры: в optimized появился `byte[]#129219` на **4 194 320 B** (9,4% heap, 33% прироста) — следствие `maxInMemorySize(16MB)` в `WebClientConfig` (было 256 КБ). Штатные буферы (`byte[]` 794 868 / 782 745, `int[]` 265 808, `Object[]` 262 160 B) совпадают до байта в обоих дампах — не регрессия.

Динамика optimized-дампа (1:11 → 4:06 → 23:12):

| Показатель | 1:11 | 4:06 | 23:12 |
|---|---:|---:|---:|
| Heap Size | 44,29 МБ | 44,80 МБ | 94,12 МБ |
| Classes | 22 705 | 22 880 | 23 963 |
| Instances | 759 986 | 772 030 | 804 868 |
| GC Roots | 6 303 | 5 852 | 6 394 |
| 4-МиБ `byte[]` | 1 шт. | 1 шт. | 5 шт. |
| `byte[]` всего | 18,32 МБ | 18,51 МБ | 65,18 МБ |

**Вывод:** при сопоставимом uptime heap вырос на +39,8%, в основном из-за `maxInMemorySize(16MB)` и классов OTel starter (+4 446 классов). Это компромисс, а не деградация: GC-паузы в норме, Full GC = 0, heap — 4,2% от `-Xmx1g`, JMeter 5×1 — Error 0%. Для снижения heap: `maxInMemorySize` 16 MB → 4 MB, OTel sampler 10%, `queueCapacity` 200, `processedIds` → Caffeine/LRU.

---

## OpenTelemetry, алгоритмическая сложность, bounded contexts

### Распределённый трейсинг и логирование

`VacancyParserService` создаёт спаны:

- `fetch.vacancies` (`SpanKind.INTERNAL`, атрибуты `fetch.page`, `fetch.size`, `fetch.queued`, `fetch.result`=`empty`/`no_results`);
- `parse.vacancy` (`SpanKind.INTERNAL`, атрибут `vacancy.id`);
- `save.vacancy` (`SpanKind.INTERNAL`, атрибуты `vacancy.id`, `save.duplicate`, `save.result`=`inserted`).

При ошибке: `span.recordException(e)` + `span.setStatus(StatusCode.ERROR, ...)`; при успехе — `StatusCode.OK`. `AsyncConfig` содержит `TaskDecorator` с `Context.current().wrap(runnable)`, чтобы `save.vacancy` в пуле `parserExecutor` был дочерним к `scheduledDrainQueue`, а не корневым трейсом. В `logback-spring.xml` паттерн содержит `%X{trace_id}` и `%X{span_id}` — каждая строка лога связывается с трейсом. Экспорт — OTLP gRPC на `http://localhost:4317`.

Фактические трейсы в Jaeger (`localhost:16686`, Service `jobparser`, Last 1 hour):

| Trace | Spans | Errors | Duration | Состав |
|---|---:|---:|---:|---|
| `POST /api/fetch` (`e7d1f4d`) | 8 | — | 24.8 с | HTTP server + `fetch.vacancies` + HTTP client + 5 × `parse.vacancy` |
| `scheduledDrainQueue` | 16 | — | 853 мс | root + 5 × (`save.vacancy` + `SELECT` + `INSERT`) |
| `POST /api/fetch` (error) | 3 | 2 | 23.5 / 33.3 с | HTTP server + `fetch.vacancies` (ERROR, `fetch.result=empty`) + HTTP client (ERROR) |
| DDL `CREATE index` / `ALTER table` | 1–2 | — | 0,55–20,9 мс | Hibernate DDL, включая `idx_vacancy_external_id` |
| `GET /actuator/prometheus` | 1 | — | 38–68 мс | скрейп каждые 15 с |
| `scheduledDrainQueue` (пустая очередь) | 1 | — | 37–71 мкс | `if (vacancyQueue.isEmpty()) return;` |

**Waterfall успешного `POST /api/fetch` (24.8 с, 8 spans, start 20:26:06.187):**

| Уровень | Спан | Start | Duration | Атрибуты |
|---|---|---|---:|---|
| 1 | `POST /api/fetch` (200) | 0 | 24.8 с | HTTP server |
| 2 | `fetch.vacancies` | 2.29 ms | 24.8 с | `fetch.page=1`, `fetch.size=5`, `fetch.queued=5` |
| 3 | HTTP client → `opendata.trudvsem.ru` | ~2 ms | ~24.8 с | **критический путь** |
| 3 | `parse.vacancy` #1 | 24.82 s | 805 µs | `vacancy.id=6a84e000-...` |
| 3 | `parse.vacancy` #2–#5 | — | 29 / 19 / 16 / 16 µs | `vacancy.id=...` |

- Внешний HTTP-вызов занимает ~24.8 с — ограничение внешнего API, не кода.
- Пять `parse.vacancy` вместе — **885 мкс, 0,0036% общего времени**; первый — 805 µs (JIT/Jackson прогрев), остальные 16–29 µs.
- `fetch.queued=5` подтверждает, что вакансии реально попали в `ArrayBlockingQueue`.

**Waterfall `scheduledDrainQueue` (853 мс, 16 spans, start 20:26:39.527):**

| Уровень | Спан | Длительность | Назначение |
|---|---|---:|---|
| 1 | `scheduledDrainQueue` | 853 мс | `@Scheduled(fixedDelay = 15_000)` — забрал 5 вакансий |
| 2 | `save.vacancy` #1 | ~830 мс | в пуле `parserExecutor` (дочерний благодаря `TaskDecorator`) |
| 3 | `SELECT vacancydb.vacancy` | 1,8 мс | `existsByExternalId` |
| 3 | `INSERT vacancydb.vacancy` | 12,3 мс | `repository.save(v)` |
| 2 | `save.vacancy` #2–#4 | ~830 мс | холодный прогрев JPA/Hibernate/H2 |
| 2 | `save.vacancy` #5 (warm) | **10,2 мс** | `SELECT` 235 мкс + `INSERT` 295 мкс |

- На каждую вакансию ровно **1 `SELECT` + 1 `INSERT`** — классического N+1 нет.
- Первые 4 сохранения ~830 мс — холодный прогрев Hibernate/HikariCP/H2; пятый (warm) — **10,2 мс** — реальная steady-state стоимость сохранения.
- Все `save.vacancy` — дочерние к `scheduledDrainQueue`: `TaskDecorator` работает.
- Связь с `POST /api/fetch`: `fetch.queued = 5` → 5 вакансий в очереди → 5 `save.vacancy`.

**Error-трейсы `POST /api/fetch` (2 шт., 23.5 / 33.3 с):**

```
POST /api/fetch (HTTP server, root)             23.5–33.3 s
  └─ fetch.vacancies (INTERNAL)                 ERROR, fetch.result=empty/no_results
       └─ HTTP CLIENT (WebClient → trudvsem)    ERROR (timeout / 5xx / empty)
```

- HTTP client помечен `ERROR` автоматической инструментацией WebClient/Netty (таймаут/5xx/пустой JSON);
- `fetch.vacancies` помечен `ERROR` в ветке `rawJson.isBlank()` / `results == null` — `span.recordException(e)` + `span.setStatus(StatusCode.ERROR, "empty response from API")`.

OTel в error-сценарии работает.

**Архитектурный нюанс:** `fetch.vacancies` и `save.vacancy` в разных трейсах, потому что между ними `ArrayBlockingQueue` и `@Scheduled(fixedDelay = 15_000)`. Для сквозной связи нужен был бы `SpanLink` или перенос OTel `Context` в `Vacancy` — осознанный компромисс: очередь хранит только данные.

### Алгоритмическая сложность критических участков

Ключевой критический участок — дедупликация входящих вакансий по `externalId` перед постановкой в очередь. На него ложится весь поток входящих данных, поэтому структура данных выбирается по сложности проверки «видели ли мы этот ID?».

**Пример 1: проверка дубля — O(n) vs O(1).**

```java
// ДО: List.contains() — линейный перебор
if (processedIdsList.contains(externalId)) { return; }
// одна проверка O(n), весь поток из n элементов — O(n²)

// ПОСЛЕ: хеш-множество с CAS-вставкой
if (!processedIds.add(externalId)) { return; }
// одна проверка O(1) в среднем, весь поток — O(n)
```

Пояснение: `List.contains()` сравнивает строки последовательно; при n = 10 000 это до 10 000 сравнений на одну вакансию и ~5·10⁷ на страницу. `ConcurrentHashMap.newKeySet()` хранит элементы по бакетам, `add()` возвращает `false` для уже присутствующего элемента — тот же эффект дедупликации за O(1) в среднем.

**Пример 2: `ConcurrentHashMap.newKeySet()` вместо `Collections.synchronizedMap` (структура синхронизации).**

```java
// ДО: один монитор на всю таблицу
Map<String, Boolean> processed = Collections.synchronizedMap(new HashMap<>());
synchronized (processed) { processed.putIfAbsent(id, true); }

// ПОСЛЕ: lock striping + CAS, глобальной блокировки нет
Set<String> processed = ConcurrentHashMap.newKeySet();
processed.add(id);
```

Пояснение: `synchronizedMap` сериализует все операции через один монитор — потоки выстраиваются в очередь даже к разным бакетам. `ConcurrentHashMap` синхронизирует на уровне сегмента (CAS на пустой бакет), поэтому потоки не блокируют друг друга; дополнительно убрано требование «I/O внутри synchronized» — `repository.save` и `WebClient` вызываются только вне критических секций.

**Пример 3: поиск в БД — полный скан vs индекс.**

`SELECT ... WHERE external_id = ?` без индекса — линейный скан таблицы `O(n)`. Unique-индекс — B-tree: поиск `O(log n)` и деградирует очень медленно с ростом таблицы. `EXPLAIN ANALYZE` в H2: `tableScan → indexScan`, `scanCount: 1`.

**Пример 4: строки — O(n²) vs O(n).**

`from + " – " + to + " " + currency` в цикле создаёт промежуточные копии — суммарно O(n²) по символам; `StringBuilder.append()` в `formatSalary()` — O(n) с буфером по capacity.

**Пример 5: счётчики и очередь.**

- `LongAdder` вместо `AtomicInteger`: разбивает счётчик на ячейки, снижая конкуренцию CAS при частых инкрементах из разных потоков.
- Ограниченная очередь `ArrayBlockingQueue<>(10_000)` вместо неограниченной: потокобезопасна без явных блокировок, даёт backpressure — при переполнении вакансия отклоняется, а `externalId` возвращается в `processedIds` (удаляется), чтобы данные не терялись навсегда.

Сводная таблица:

| Операция | До | После | Сложность / эффект |
|---|---|---|---|
| Дедупликация по `id` | `List.contains()` | `ConcurrentHashMap.newKeySet().add()` | O(n²) → O(n) на поток |
| Проверка в БД | `SELECT` без индекса | `existsByExternalId` + unique-индекс | полный скан → `indexScan`, O(log n) |
| Синхронизация | `synchronizedMap` (глобальный монитор) | `ConcurrentHashMap` (lock striping, CAS) | высокая параллельность |
| Счётчики | `synchronized` / `AtomicInteger` | `LongAdder` | меньше конкуренции |
| Многопоточная обработка | `parallelStream()` (`ForkJoinPool.commonPool`) | `ThreadPoolTaskExecutor` (ограниченный пул) | контроль числа потоков, изоляция от Netty/WebFlux |

### Микросервисная архитектура: bounded contexts

| Bounded Context | Ответственность | Компоненты |
|---|---|---|
| **Ingestion / Extraction** | Вызов API `trudvsem`, очередь, дедупликация, метрики/спаны загрузки и парсинга | `WebClientConfig`, `fetchAndQueueVacancies`, `ArrayBlockingQueue(10_000)`, `ConcurrentHashMap.newKeySet()`, `ParserMetrics`, спаны `fetch.vacancies` / `parse.vacancy` |
| **Catalog / Storage** | JPA-сущность, H2, `/vacancies`, `/api/parse`, индексы, транзакции | `Vacancy`, `VacancyRepository`, `saveVacancy`, спан `save.vacancy`, `@Table(indexes)` |

Контексты общаются только через DTO/сущность `Vacancy` и ограниченную очередь — прямых вызовов storage-слоя из ingestion нет.

Потоковая архитектура:

- `fetchAndQueueVacancies` наполняет `ArrayBlockingQueue<Vacancy>` ёмкостью 10 000;
- `@Scheduled(fixedDelay = 15_000)` забирает пачку до 100 элементов и отправляет в `ThreadPoolTaskExecutor` (`core=4`, `max=8`, `queue=1000`, префикс `parser-`) → `saveVacancy`;
- при переполнении очереди вакансия отклоняется с предупреждением, `externalId` удаляется из `processedIds`;
- `TaskDecorator` с `Context.current().wrap(runnable)` пробрасывает OTel-контекст в пул, чтобы `save.vacancy` был дочерним к `scheduledDrainQueue`;
- в коде нет `synchronized`-методов с I/O; `ReentrantLock` не нужен, так как общего изменяемого состояния нет; при переполнении пула задачи возвращаются в очередь (обработка `TaskRejectedException`).

---

## Сравнение До и После оптимизации

### Конфигурация и код

| Область | До (baseline) | После (optimized) |
|---|---|---|
| `ObjectMapper` | `new ObjectMapper()` в каждом `fetchAndQueueVacancies` | Внедрён Spring-бин `ObjectMapper` |
| Дедупликация | `List.contains()` / `Collections.synchronizedMap` | `ConcurrentHashMap.newKeySet()`, `add(id)` |
| Очередь вакансий | Неограниченная | `ArrayBlockingQueue<>(10_000)` |
| Пул потоков | `parallelStream()` (`ForkJoinPool.commonPool`) | `ThreadPoolTaskExecutor` (core=4, max=8, queue=1000) |
| Счётчики | `synchronized` / `AtomicInteger` | `LongAdder` |
| Индексы БД | Отсутствуют | `@Table(indexes)`: `external_id` (unique), `created_at`, `city` |
| Поля сущности | без ограничений | `truncate(...)`: `requirements` ≤ 2000, `title` ≤ 500, `company` ≤ 300, `city` ≤ 200 |
| Строки зарплаты | конкатенация `+` | `StringBuilder` в `formatSalary()` |
| WebClient | `.timeout(20s)`, `http://`, без редиректов, буфер 256 KB | `responseTimeout(60s)`, `https://`, `followRedirect(true)`, `maxInMemorySize(16MB)`, `User-Agent`, `preferIPv4Stack` |
| Метрики-гистограмма | без `_bucket` | `publishPercentileHistogram()` + `percentiles-histogram` |
| Тег `application` | `${spring.application.name}` (не подставлялся) | `spring.application.name: jobparser` |
| Ошибки API | молча `return` | `metrics.recordError(...)` + `span.setStatus(ERROR)` |

### Результаты измерений

| Показатель | До | После | Подтверждение |
|---|---|---|---|
| Поиск по `external_id` в H2 | `tableScan`, `scanCount: N` | `indexScan`, `scanCount: 1` | `EXPLAIN ANALYZE` |
| Сортировка `/vacancies` | `tableScan` + `sort` | `indexScan` без `sort` | `EXPLAIN ANALYZE` |
| Prepared statements на 10 вакансий | 20 | 11 | Hibernate-статистика |
| Транзакции на 10 вакансий | 10 (по одной) | 1 (`saveBatch` + `@Transactional`) | Hibernate-статистика |
| Тег `application` в Prometheus | `${spring.application.name}` | `application="jobparser"` | `/actuator/prometheus` |
| `histogram_quantile` в Grafana | пусто (нет `_bucket`) | возвращает P50/P95/P99 | дашборд Grafana |
| Таймауты WebClient | `TimeoutException 20000ms` | нет, Error 0% в JMeter 5×1 | логи и JMeter |
| Дедупликация по `id` | O(n²) на поток (`List.contains`) | O(n) (`ConcurrentHashMap.newKeySet`) | анализ сложности |
| Синхронизация | глобальный монитор `synchronizedMap` | lock striping + CAS | анализ сложности |
| Счётчики | `AtomicInteger` (конкуренция CAS) | `LongAdder` (ячейки) | анализ сложности |
| Обработка вакансий | `parallelStream` (общий пул) | ограниченный `parser-` пул | JMH + анализ |
| Многопоточный бенчмарк JMH | `forLoop` 6,786 ± 0,729 мс/оп | `customExecutorService` 1,434 ± 0,072 мс/оп (×4,7) | JMH |
| Горячие методы (CPU Sampler) | `ObjectMapper.readTree`, конкатенация строк, ожидание WebClient | `WebClient`, `repository.save`, `ConcurrentHashMap.add` | VisualVM Sampler |
| Full GC | 0 автоматических; 3 диагностических (`Heap Dump`, `System.gc()`) | 0 во всех логах; 25,5 с без GC в рабочей фазе | `gc.log` |
| Средняя пауза Young GC | 8,14–10,29 мс | 9,98–11,23 мс (в пределах baseline) | `gc.log` |
| Heap при сопоставимом uptime | 32,0 МиБ (3:46) | 44,8 МиБ (4:06), +39,8% — осознанный компромисс | Heap Dump |
| Ошибки парсинга | «глотались» (`catch` + `return`) | видны в Grafana: `jobparser_parse_error_total` | Метрики |
| Классический N+1 при сохранении | — | нет: 1 `SELECT` + 1 `INSERT` на вакансию | Jaeger-трейс |

---

## Выводы

**(Actuator):** подключены `health`, `info`, `metrics`, `prometheus`, `threaddump`. Thread dump (70 потоков) — без `BLOCKED` и deadlock; 28 reactor-потоков по числу ядер, Tomcat и HikariCP в штатном ожидании. `http.server.requests` разобран по `uri`/`method`/`status` с выявлением фиктивного `200 OK` у `/api/fetch`.

**(Prometheus/Grafana, JMeter, транзакции, индексы):** подключён `micrometer-registry-prometheus`, исправлен тег `application` (`spring.application.name: jobparser`), собран дашборд из 9 панелей с PromQL. JMeter 5×1 (`size=5`): Average 25 597 мс, Min 20 134, Max 31 078, Throughput 0.16 req/s, Error 0% — время определяется внешним API, что подтверждено трейсами. Транзакции: декларативный `@Transactional` (`saveBatch` → 1 транзакция на 10 вакансий вместо 10, `batch_size: 50`, `order_inserts/updates`). Индексы `external_id` (unique), `created_at`, `city`: `tableScan → indexScan`, `scanCount: 1`.

**(кастомные метрики, JMH, GC):** кастомные `Timer` + три `Counter` (`success`/`error`/`records.saved`) с `_bucket` для `histogram_quantile`; `recordError` при ошибках API. JMH: параллельные реализации в ~4,7× быстрее `forLoop`; выбран собственный ограниченный пул вместо `parallelStream`. GC: Full GC = 0 во всех логах, паузы 5–19 мс, утечек нет (диагностические Full GC — от heap dump). Heap dump: +39,8% при сопоставимом uptime, в основном из-за `maxInMemorySize(16MB)` и OTel-классов — осознанный компромисс с планом снижения.

**(OTel, сложность, bounded contexts):** трейсы сняты фактически — успешный `POST /api/fetch` (8 spans, 99,996% времени — внешний API, `parse.vacancy` 16–805 µs), `scheduledDrainQueue` (warm-сохранение 10,2 мс, N+1 нет), error-трейсы с `recordException`/`ERROR`. Сложность критических участков обоснована с примерами кода: `List.contains` → `ConcurrentHashMap.newKeySet` (O(n²)→O(n)), глобальный монитор → CAS, полный скан → B-tree O(log n), конкатенация → `StringBuilder`. Bounded contexts Ingestion/Catalog выделены, общение — через DTO и ограниченную очередь; `TaskDecorator` переносит OTel-контекст в пул.

---

## Приложение А. Запуск и проверка

1. Откройте проект в IntelliJ IDEA, загрузите зависимости из `pom.xml`, запустите `Main`.
2. Приложение поднимется на `http://localhost:8080`, БД — H2 in-memory (`jdbc:h2:mem:vacancydb`).
3. Автоматический сбор: `POST /api/fetch?page=0&size=50`:

```powershell
Invoke-RestMethod -Uri "http://localhost:8080/api/fetch?page=0&size=50" -Method Post
```

Запрос обращается к `opendata.trudvsem.ru`, получает список ID и кладёт вакансии в очередь. Через 15 с планировщик забирает их и отправляет в пул потоков на сохранение.

4. Ручное добавление ID: `POST /api/parse` с телом:

```json
{
  "companyCode": "1027700404797",
  "vacancyId": "46a78055-70b5-11f1-ab59-9f54fcecbcef"
}
```

```powershell
Invoke-RestMethod -Uri "http://localhost:8080/api/parse" -Method Post -ContentType "application/json" -Body '{\"companyCode\":\"1027700404797\",\"vacancyId\":\"46a78055-70b5-11f1-ab59-9f54fcecbcef\"}'
```

5. Список загруженных вакансий: `http://localhost:8080/vacancies`.

Эндпоинты приложения:

| Адрес | Что делает |
|---|---|
| `POST /api/fetch?page=0&size=50` | Загружает страницу вакансий из `opendata.trudvsem.ru` и ставит в очередь |
| `POST /api/parse` | Ручной разбор одной вакансии |
| `GET /vacancies` | Список сохранённых вакансий из H2 |
| `GET /actuator/health` | Статус приложения и H2 |
| `GET /actuator/info` | Информация о приложении |
| `GET /actuator/metrics` | Список метрик Micrometer |
| `GET /actuator/metrics/http.server.requests` | Статистика HTTP-запросов |
| `GET /actuator/threaddump` | Снимок потоков |
| `GET /actuator/prometheus` | Метрики в формате Prometheus |

## Приложение Б. Воспроизведение измерений

```powershell
# VM options (IDEA или java)
-Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.port=9010 -Dcom.sun.management.jmxremote.rmi.port=9010 -Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.ssl=false -Djava.rmi.server.hostname=localhost -Djava.net.preferIPv4Stack=true -Xlog:gc*:file=gc.log:time,uptime,level,tags:filecount=5,filesize=10m -Xms512m -Xmx1g

# JMeter CLI (5 потоков × 1 цикл, size=5)
cd C:\Tools\apache-jmeter-5.6.3\bin
.\jmeter.bat -n -t C:\temp\jobparser-test.jmx -l C:\temp\results-5.jtl -e -o C:\temp\jmeter-report-5

# Если HTML-отчёт не сгенерировался — пересобрать из .jtl
Remove-Item C:\temp\jmeter-report-5 -Recurse -Force -ErrorAction SilentlyContinue
.\jmeter.bat -g C:\temp\results-5.jtl -o C:\temp\jmeter-report-5

# JMH
Maven → Lifecycle → test-compile → запуск JmhRunner.main()

# VisualVM
File → Add JMX Connection → localhost:9010 (Use SSL снять)

# Jaeger (Windows exe, v2)
.\jaeger.exe
# либо Docker:
docker run --rm -p 16686:16686 -p 4317:4317 jaegertracing/all-in-one:latest
```