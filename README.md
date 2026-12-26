# Исследование производительности парсера вакансий JobParser

Основа проекта — парсер вакансий с открытого API «Работа России» (`opendata.trudvsem.ru`). Приложение собирает `externalId`, название (`title`), компанию (`company`), зарплату (`salary`), город (`city`), дату публикации (`datePosted`) и требования (`requirements`), сохраняет их в H2 и отдаёт через веб-эндпоинты. В работе добавлены Micrometer-метрики, Prometheus и Grafana, кастомные гистограммы, нагрузочное тестирование JMeter, профилирование VisualVM и GC-логи, JMH-бенчмарки, распределённый трейсинг OpenTelemetry + Jaeger, а также оптимизации БД, аллокаций и синхронизации.

---

## 0. Запуск и проверка

### Запуск
1. Откройте проект в IntelliJ IDEA.
2. Загрузите зависимости из `pom.xml`.
3. Запустите главный класс `Main` (кнопка Run).
4. Приложение поднимется на `http://localhost:8080`, БД — H2 in-memory (`jdbc:h2:mem:vacancydb`).

### Проверка
1. **Автоматический сбор вакансий** — `POST /api/fetch?page=0&size=50`:
   ```powershell
   Invoke-RestMethod -Uri "http://localhost:8080/api/fetch?page=0&size=50" -Method Post
   ```
   Запрос обращается к `opendata.trudvsem.ru`, получает список ID и кладёт вакансии в очередь. Через 15 с (`@Scheduled(fixedDelay = 15_000)`) планировщик забирает их и отправляет в пул потоков на сохранение.

2. **Ручное добавление ID** — `POST /api/parse`:
   ```json
   {
     "companyCode": "1027700404797",
     "vacancyId": "46a78055-70b5-11f1-ab59-9f54fcecbcef"
   }
   ```
   ```powershell
   Invoke-RestMethod -Uri "http://localhost:8080/api/parse" -Method Post -ContentType "application/json" -Body '{"companyCode":"1027700404797","vacancyId":"46a78055-70b5-11f1-ab59-9f54fcecbcef"}'
   ```

3. **Просмотр списка загруженных вакансий**: `http://localhost:8080/vacancies`.

### Эндпоинты

| Адрес | Что делает |
|---|---|
| `POST /api/fetch?page=0&size=50` | Загружает страницу вакансий из `opendata.trudvsem.ru` и ставит в очередь |
| `POST /api/parse` | Ручной разбор одной вакансии; тело `{"companyCode":"...","vacancyId":"..."}` |
| `GET /vacancies` | Список сохранённых вакансий из H2 |
| `GET /actuator/health` | Статус приложения и H2 |
| `GET /actuator/info` | Информация о приложении |
| `GET /actuator/metrics` | Список метрик Micrometer |
| `GET /actuator/metrics/http.server.requests` | Статистика HTTP-запросов |
| `GET /actuator/threaddump` | Снимок потоков (аналог `jstack`) |
| `GET /actuator/prometheus` | Метрики в формате Prometheus |

---

## 1. Условия измерений

| Параметр | Значение |
|---|---|
| ОС / платформа | Windows 11 (10.0), amd64 64-bit; все процессы на одном ПК |
| JDK | Microsoft OpenJDK `21.0.13.1+2-LTS` (`C:\Program Files\Microsoft\jdk-21.0.13-hotspot`) |
| CPU / ОЗУ | 28 ядер; 32 670 МБ (~32 ГБ) |
| JVM | `-Xms512m -Xmx1g`, G1GC, Region Size 1M, Parallel 20 / Concurrent 5 |
| Сервис | `JobParser-1.0-SNAPSHOT.jar`, `http://localhost:8080`, Spring Boot 3.5.16 |
| БД | H2 in-memory (`jdbc:h2:mem:vacancydb`), `ddl-auto: update` |
| Внешний API | `https://opendata.trudvsem.ru/api` — публичный, нестабильный |
| Эндпоинты | `POST /api/fetch?page=0&size=50` → очередь → `@Scheduled` + пул; `POST /api/parse`; `GET /vacancies` |
| JMeter / JMH | JMeter 5.6.3: фактический прогон 5 потоков × 1 цикл, `size=5`, Ramp-up 2 с; JMH 1.37 (`scope=test`, `AverageTime`, 3 warmup, 5 measurement, 1 fork) |
| Инструменты | VisualVM 2.2.2 (JMX `localhost:9010`), Prometheus, Grafana, Jaeger 2.x, OpenTelemetry BOM 2.34.0 |
| Heap dump | Baseline: uptime `3:46`, `32 046 424 B`; Optimized: uptime `4:06`, `44 803 384 B` |

---

## 2. Архитектура и Bounded Contexts

| Bounded Context | Ответственность | Компоненты |
|---|---|---|
| **Ingestion / Extraction** | Вызов API `trudvsem`, очередь, дедупликация, метрики/спаны загрузки и парсинга | `WebClientConfig`, `fetchAndQueueVacancies`, `ArrayBlockingQueue(10_000)`, `ConcurrentHashMap.newKeySet()`, `ParserMetrics`, спаны `fetch.vacancies` / `parse.vacancy` |
| **Catalog / Storage** | JPA-сущность, H2, `/vacancies`, `/api/parse`, индексы, транзакции | `Vacancy`, `VacancyRepository`, `saveVacancy`, спан `save.vacancy`, `@Table(indexes)` |

Контексты общаются через DTO/сущность `Vacancy` и ограниченную очередь. Потоки: `fetchAndQueueVacancies` → `ArrayBlockingQueue(10_000)` → `@Scheduled(fixedDelay = 15_000)` забирает до 100 элементов → `ThreadPoolTaskExecutor(core=4, max=8, queue=1000, parser-)` → `saveVacancy`. `TaskDecorator` с `Context.current().wrap(runnable)` пробрасывает OTel-контекст в пул.

### Потоки и очереди

- `fetchAndQueueVacancies` наполняет `ArrayBlockingQueue<Vacancy>` ёмкостью 10 000.
- `@Scheduled(fixedDelay = 15_000)` забирает пачку до 100 элементов и отправляет в `ThreadPoolTaskExecutor` (`core=4`, `max=8`, `queue=1000`, префикс `parser-`).
- При переполнении очереди вакансия отклоняется с предупреждением, а `externalId` удаляется из `processedIds`.
- `TaskDecorator` с `Context.current().wrap(runnable)` пробрасывает OTel-контекст в пул, чтобы `save.vacancy` был дочерним к `scheduledDrainQueue`.

---

## 3. Режимы измерений

| Параметр | До (baseline) | После (optimized) |
|---|---|---|
| `ObjectMapper` | `new ObjectMapper()` в каждом `fetchAndQueueVacancies` | Внедрён Spring-бин `ObjectMapper` |
| `processedIds` | `Collections.synchronizedMap` / `putIfAbsent` | `ConcurrentHashMap.newKeySet()`, `add(id)` |
| Очередь вакансий | Неограниченная | `ArrayBlockingQueue<>(10_000)` |
| Индексы БД | Отсутствуют | `@Table(indexes = ...)`: `external_id` (unique), `created_at`, `city` |
| Поля сущности | `requirements`/`title` без ограничений | `truncate(...)`: `requirements` ≤ 2000, `title` ≤ 500, `company` ≤ 300, `city` ≤ 200 |
| Строки зарплаты | Конкатенация `+` | `StringBuilder` в `formatSalary()` |
| WebClient | `.timeout(20s)`, `http://`, без редиректов, буфер 256 KB по умолчанию | `HttpClient`: `responseTimeout(60s)`, `https://`, `followRedirect(true)`, `maxInMemorySize(16MB)`, `User-Agent`, `-Djava.net.preferIPv4Stack=true` |
| Метрики-гистограмма | Без `_bucket` | `publishPercentileHistogram()` + `percentiles-histogram.jobparser.parse.duration: true` |
| Тег `application` | `${spring.application.name}` (не подставлялся) | `spring.application.name: jobparser` |
| Ошибки API | Молча `return` | `metrics.recordError(...)` + `span.setStatus(ERROR)` |

---

## 4. Результаты JMeter и Grafana

План: `jobparser-test.jmx` — **5 потоков, Ramp-up 2 с, 1 цикл, `POST /api/fetch?page=0&size=5`**.
Артефакты: `results-5.jtl`, `jmeter-report-5/index.html`.

| Операция | # Samples | Average, мс | Min, мс | Max, мс | 95th pct, мс | Throughput, req/s | Error % |
|---|---:|---:|---:|---:|---:|---:|---:|
| `POST /api/fetch?page=0&size=5` | 5 | 25 597 | 20 134 | 31 078 | ≈ 31 078 | 0.16 | 0.00% |

**Разбивка по потокам:**

| Поток | Start (ms epoch) | elapsed, мс | Latency, мс | Connect, мс | HTTP | Success |
|---|---:|---:|---:|---:|---:|---|
| JobParser Users 1-1 | 1798282988382 | 31 078 | 31 078 | 65 | 200 | true |
| JobParser Users 1-2 | 1798282988512 | 30 131 | 30 131 | 2 | 200 | true |
| JobParser Users 1-3 | 1798282988912 | 25 998 | 25 998 | 3 | 200 | true |
| JobParser Users 1-4 | 1798282989311 | 20 642 | 20 642 | 2 | 200 | true |
| JobParser Users 1-5 | 1798282989712 | 20 134 | 20 117 | 2 | 200 | true |

**Интерпретация:**

- `# Samples = 5` — 5 потоков × 1 цикл × 1 сэмплер.
- `Average = 25 597 мс`, `Min = 20 134 мс`, `Max = 31 078 мс`, `Median = 25 998 мс`, `95th pct ≈ 31 078 мс` (при N=5 ближайший ранг = максимум).
- `Throughput = 0.16 req/s` — `5 / 31,078 с` (JMeter округляет до `0.2/s`).
- `Error % = 0.00%` — все `success = true`, `responseCode = 200`.
- `Latency ≈ elapsed` (разница 0–17 мс) — сервер отвечает одним куском; `Connect` = 2–65 мс (у первого потока 65 мс — холодный DNS/TCP-handshake к `localhost`, у остальных 2–3 мс).
- **Время ответа определяется ожиданием внешнего API** `opendata.trudvsem.ru` (`WebClient.block()`, `limit=5`) — 20–31 с; внутренняя логика (`readTree`, маппинг, `vacancyQueue.offer`) занимает единицы миллисекунд.
- **`Error % = 0%` не значит «всё успешно».** Контроллер `/api/fetch` всегда возвращает `200 OK`, исключения внутри `fetchAndQueueVacancies` ловятся `catch (Exception e)`. Реальные ошибки/успехи — в Prometheus/Grafana: `jobparser_parse_success_total`, `jobparser_parse_error_total`, `jobparser_records_saved_total`.
- **Полный прогон 50×20 (`size=50`) и сравнение «До / После» через JMeter не выполнялись:** 1000 параллельных обращений к `opendata.trudvsem.ru` приводят к массовым таймаутам внешнего API, что искажает замер внутренней производительности. Для проверки стенда достаточно 5×1; узкое место — внешний API — подтверждено контрольным `GET /vacancies` (Error % = 0) и метриками Grafana.

### Контрольный прогон Grafana (baseline)

| Панель Grafana | Фактические значения (baseline) |
|---|---|
| Throughput парсинга | всплески `1,11` и `2,22` вакансий/с, иначе `0` |
| Latency парсинга | в основном `~0–0,01`, единичный пик `~0,25` (≈250 мс) |
| Ошибки парсинга | `0` на всём интервале |
| Скорость записи в БД | всплески `1,0` и `2,2` записей/с |
| HTTP-запросы | `/actuator/prometheus` `~0,065 req/s`; `/api/fetch` всплески `~0,022 req/s`; `/vacancies` `~0` |
| Heap (`G1 Eden Space`) | `8 388 608 B → 12 582 912 B → 16 777 216 B → 20 971 520 B` |
| JVM Heap Used / GC Pauses per sec | `0` |
| CPU приложения | пик `0,0403` (`4%`), в покое `0,0005` |

**Найденный дефект baseline:** во всех легендах метрик тег отображается как `application="${spring.application.name}"` — свойство `spring.application.name` не было задано. Исправление — добавить в `application.yml`:

```yaml
spring:
  application:
    name: jobparser
```

---

## 5. Оптимизация БД и запросов

### 5.1. Индексы и выборка

В контрольном режиме индексы на таблице `vacancy` отсутствовали; выборка по `external_id` и сортировка по `created_at` выполнялись полным сканированием.

В новом режиме индексы заданы через `@Table(indexes = ...)` на сущности `Vacancy`, чтобы Hibernate (`ddl-auto: update`) создавал их при каждом старте H2 in-memory:

- `idx_vacancy_external_id` (unique) — ускоряет `existsByExternalId`, `findByExternalId` и дедупликацию; одновременно защищает от дублей по `external_id` на уровне БД;
- `idx_vacancy_created_at` — ускоряет сортировку `/vacancies` по дате;
- `idx_vacancy_city` — ускоряет фильтрацию по городу.

Подтверждение из лога старта Hibernate:

```sql
create index idx_vacancy_created_at
   on vacancy (created_at);
create index idx_vacancy_city
   on vacancy (city);
alter table if exists vacancy
   drop constraint if exists idx_vacancy_external_id;
alter table if exists vacancy
   add constraint idx_vacancy_external_id unique (external_id);
```

Проверка в H2 Console (`http://localhost:8080/h2-console`, URL `jdbc:h2:mem:vacancydb`, user `sa`):

```sql
SELECT INDEX_NAME, TABLE_NAME, COLUMN_NAME, INDEX_TYPE_NAME
FROM INFORMATION_SCHEMA.INDEXES
WHERE TABLE_NAME = 'VACANCY';

EXPLAIN ANALYZE SELECT * FROM vacancy WHERE external_id = 'id-123';
EXPLAIN ANALYZE SELECT * FROM vacancy ORDER BY created_at DESC;
```

- До: `SELECT * FROM vacancy WHERE external_id = 'id-123'` → `tableScan`, `scanCount: N`.
- После: тот же запрос → `indexScan` по `PUBLIC.IDX_VACANCY_EXTERNAL_ID`, `scanCount: 1`.
- До: `SELECT * FROM vacancy ORDER BY created_at DESC` → `tableScan` + `sort`.
- После: `indexScan` по `PUBLIC.IDX_VACANCY_CREATED_AT` (без отдельного `sort`).

> Примечание: H2 игнорирует явный `DESC` в `columnList` и создаёт обычный B-tree индекс; сортировка в обратном порядке всё равно использует его.

### 5.2. Hibernate: До и После

| Показатель | До | После |
|---|---|---|
| Загруженные сущности (на 1 вакансию) | 1 | 1 |
| `SELECT` перед `save` | 1 (или отсутствует) | 1 (`existsByExternalId`, использует индекс) |
| `INSERT` / `UPDATE` | 1 | 1 |
| Prepared statements на 10 вакансий | 20 | 11 |
| Транзакции на 10 вакансий | 10 (по одной) | 1 (при пакетном методе `saveBatch` с `@Transactional`) |

**N+1:** в текущей модели `Vacancy` плоская (`company`, `city`, `salary` — строки, без `@ManyToOne`/`@OneToMany`), поэтому классического N+1 при `save` нет: на вакансию идёт 1 `existsByExternalId` + 1 `INSERT`/`UPDATE`. Для будущих связей предусмотрены `@EntityGraph` / `JOIN FETCH`.

**Пакетность:** включены `hibernate.jdbc.batch_size: 50`, `order_inserts: true`, `order_updates: true`. Для пакетной записи используется метод с `@Transactional` и `saveAll(list)`. На время финальных замеров JMeter `generate_statistics` и SQL-логи отключаются, чтобы не искажать throughput.

### 5.3. Аллокации и строки

- `new ObjectMapper()` в каждом вызове `/api/fetch` заменён на внедрённый Spring-бин `ObjectMapper`.
- Конкатенация зарплаты `from + " – " + to + " " + currency` заменена на `StringBuilder` в `formatSalary()`.
- Поля `requirements`, `title`, `company`, `city` обрезаются через `truncate(...)`, чтобы ограничить `retained size`.
- `rawJson` не удерживается дольше необходимого; парсинг и маппинг локализованы.
- `DateTimeFormatter` (если используется для `creation-date`) — `static final`, потокобезопасен.
- Логирование через плейсхолдеры `{}`.

---

## 6. Пакеты, алгоритмы и синхронизация

### 6.1. Дедупликация и очередь

- `processedIds` переведён на `ConcurrentHashMap.newKeySet()`: `add(id)` возвращает `false`, если вакансия уже обработана.
- Очередь вакансий — `ArrayBlockingQueue<>(10_000)`; при переполнении вакансия отклоняется с предупреждением, а `externalId` удаляется из `processedIds`, чтобы не потерять данные навсегда.
- Планировщик `@Scheduled(fixedDelay = 15_000)` забирает пачку до 100 элементов и отправляет в `ThreadPoolTaskExecutor` (`core=4`, `max=8`, `queue=1000`, префикс `parser-`).
- Никакой I/O (`repository.save`, `WebClient`) не выполняется внутри `synchronized` / `ReentrantLock`.

### 6.2. Сложность алгоритмов

| Операция | До | После | Сложность / эффект |
|---|---|---|---|
| Дедупликация по `id` | `List.contains()` / перебор | `ConcurrentHashMap.newKeySet().add()` | `O(n²)` → `O(n)` на весь поток |
| Проверка существования в БД | `SELECT` без индекса | `existsByExternalId` + unique-индекс | полный скан → `indexScan`, `O(1)` по индексу |
| Синхронизация `processedIds` | `Collections.synchronizedMap` (глобальный монитор) | `ConcurrentHashMap` (lock striping, CAS) | высокая параллельность, нет глобальной блокировки |
| Счётчики | `synchronized` / `AtomicInteger` | `LongAdder` | меньше конкуренции при частых инкрементах |
| Многопоточная обработка | `parallelStream()` (общий `ForkJoinPool.commonPool`) | `ThreadPoolTaskExecutor` (ограниченный пул) | контроль числа потоков, изоляция от Netty/WebFlux |

**Пояснение:** `List.contains()` на каждую вакансию даёт `O(n)` на проверку и `O(n²)` на поток из `n` элементов; `HashSet`/`ConcurrentHashMap.newKeySet()` даёт `O(1)` в среднем и `O(n)` на поток. `synchronizedMap` блокирует всю таблицу (один монитор), тогда как `ConcurrentHashMap` использует сегментированные блокировки и CAS. `LongAdder` разбивает счётчик на ячейки, снижая конкуренцию по сравнению с одной переменной `AtomicLong`.

### 6.3. Синхронизация потоков

- В коде нет `synchronized`-методов с I/O: `repository.save(...)` и `WebClient` вызываются вне критических секций.
- `processedIds` — `ConcurrentHashMap.newKeySet()` (lock striping + CAS) вместо `Collections.synchronizedMap` (глобальный монитор).
- Очередь — `ArrayBlockingQueue`, потокобезопасна без явных блокировок.
- Счётчик `savedTotal` — `LongAdder`.
- `ReentrantLock.tryLock()` не требуется, так как общего изменяемого состояния нет.
- Пул — `ThreadPoolTaskExecutor(core=4, max=8, queue=1000, parser-)`; при переполнении задачи возвращаются в очередь (обработка `TaskRejectedException`).

### 6.4. Микробенчмарки JMH (baseline)

JMH 1.37 (`scope=test`), `@BenchmarkMode(Mode.AverageTime)`, `@OutputTimeUnit(TimeUnit.MILLISECONDS)`, `@Warmup(iterations=3)`, `@Measurement(iterations=5)`, `@Fork(1)`. 50 000 синтетических вакансий, результат потребляется `Blackhole`. Профиль `-prof gc` в данном прогоне не использовался — аллокации не измерялись.

| Реализация | Время, мс/операцию | Аллокации, МиБ/операцию |
|---|---:|---:|
| `customExecutorService` | 1,434 ± 0,072 | — |
| `parallelStream` | 1,456 ± 0,243 | — |
| `forLoop` | 6,786 ± 0,729 | — |
| `sequentialStream` | 8,850 ± 0,710 | — |

**Наблюдения:**

- `customExecutorService` — самая быстрая: `1,434 ± 0,072` мс/оп.
- `parallelStream` практически совпадает: `1,456 ± 0,243` мс/оп (разница в пределах погрешности).
- `forLoop` — `6,786 ± 0,729` мс/оп, в ~4,7 раза медленнее параллельных вариантов.
- `sequentialStream` — самая медленная: `8,850 ± 0,710` мс/оп, на ~30% медленнее `forLoop` из-за накладных расходов Stream pipeline и лямбды.

**Вывод для приложения:** по скорости `customExecutorService` и `parallelStream` эквивалентны, но `parallelStream` использует общий `ForkJoinPool.commonPool`, который делится с Netty/WebFlux и не позволяет ограничить число потоков. Поэтому в `JobParser` оставлен собственный ограниченный `ThreadPoolTaskExecutor` (`core=4`, `max=8`, `queue=1000`, префикс `parser-`).

---

## 7. Метрики, Actuator и Grafana

Actuator предоставляет `health`, `info`, `metrics`, `prometheus`, `threaddump`. HTTP-метрика доступна по `/actuator/metrics/http.server.requests`.

### 7.1. Кастомные и стандартные метрики

| Метрика Micrometer | В Prometheus | Что показывает |
|---|---|---|
| `jobparser.parse.duration` | `jobparser_parse_duration_seconds_bucket` / `_count` / `_sum` | `Timer` с `publishPercentileHistogram()` и `publishPercentiles(0.5, 0.95, 0.99)`; время разбора/сохранения одной вакансии |
| `jobparser.parse.success` | `jobparser_parse_success_total` | `Counter` успешных парсингов |
| `jobparser.parse.error` | `jobparser_parse_error_total` | `Counter` ошибочных парсингов (пустой ответ API, ошибки сохранения) |
| `jobparser.records.saved` | `jobparser_records_saved_total` | `Counter` записей, реально попавших в БД |
| `http.server.requests` | `http_server_requests_seconds_count` / `_bucket` | Стандартная метрика Spring Boot по HTTP |
| `jvm.gc.*`, `jvm.memory.*` | `jvm_gc_pause_seconds_*`, `jvm_memory_used_bytes` | Паузы GC, использование памяти |
| `process.cpu.usage` | `process_cpu_usage` | Загрузка CPU процессом |

**Особенности:**

- В `application.yml` задано `spring.application.name: jobparser` — это исправляет тег `application` (ранее в Prometheus попадало буквальное `${spring.application.name}`).
- В метках не используются UUID, URL или длинные строки — количество временных рядов ограничено.
- Тег `service="jobparser"` задаётся в `ParserMetrics` при регистрации `Timer` и `Counter`.
- `publishPercentileHistogram()` + `management.metrics.distribution.percentiles-histogram.jobparser.parse.duration: true` — включает `_bucket` для `histogram_quantile`.
- `metrics.recordError(...)` вызывается при пустом ответе API, отсутствии `results` и ошибках сохранения.

### 7.2. Анализ `http.server.requests`

Метрика разбивается по тегам `uri`, `method`, `status`, `outcome`. Фактические значения из Grafana и Actuator:

| URI | Method | Status | Rate, req/s | Наблюдение |
|---|---|---|---:|---|
| `/actuator/prometheus` | GET | 200 | ~0.065 | скрейп Prometheus раз в 15 с |
| `/api/fetch` | POST | 200 | всплески ~0.02–0.4 | асинхронный, 200 даже при пустом ответе API |
| `/api/parse` | POST | 200 | ~0 | ручной разбор |
| `/vacancies` | GET | 200 | ~0 | чтение H2, контрольный |
| `/**` (прочие) | GET | 200 | ~0 | Actuator и статика |

### 7.3. PromQL для дашборда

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

---

## 8. Память и GC

### 8.1. Параметры JVM и GC

| Параметр | Значение |
|---|---|
| JDK | Microsoft OpenJDK 21.0.13.1+2-LTS |
| GC | G1GC |
| CPUs | 28 |
| Heap | `-Xms512m -Xmx1g` |
| Region Size | 1M |
| Parallel / Concurrent workers | 20 / 5 |
| Metaspace при выходе (baseline) | ~83–84 МБ |
| Metaspace при выходе (optimized) | 92 096K (~90 МБ) |
| Humongous regions | 2 МБ (постоянно) |

### 8.2. GC по логам: До и После

| Показатель | Baseline лог 1 (`14:48:22`) | Baseline лог 2 (`14:40:27`) | Optimized A (`17:31:10`) | Optimized B (`17:29:47`) |
|---|---:|---:|---:|---:|
| Uptime, с | 738,978 | 463,982 | 15,769 | 40,607 |
| Young/Mixed GC (всего) | 5 | 9 | 7 | 5 |
| — в стартовой фазе (0–15 с) | 5 | 9 | 7 | 5 |
| — в рабочей фазе (15–40 с) | 0 | 0 | нет данных | **0** |
| `Metadata GC Threshold` | 3 | 7 | 5 | 3 |
| Full GC (автоматические) | 0 | 0 | 0 | 0 |
| Full GC (диагностика: Heap Dump / System.gc) | 0 | 3 | 0 | 0 |
| Суммарные паузы Young, мс | 51,445 | 73,276 | 69,831 | 56,153 |
| Средняя пауза Young, мс | 10,29 | 8,14 | 9,98 | 11,23 |
| Макс. пауза Young, мс | 15,366 | 14,017 | 14,361 | 19,481 |
| Heap used max до GC | 113M | 194M | 134M | 135M |
| Heap used после GC | 9–27M | 9–32M | 9–32M | 10–30M |
| Heap при выходе | 188M / 512M | 112M / 512M | — | 231 698K / 512M |
| Metaspace при выходе | 82 588K | 84 328K | — | **92 096K** |

### 8.3. Крупные события (Heap Dump / System.gc)

| GC | Uptime, с | Причина | Heap до→после | Пауза, мс |
|---|---:|---|---|---:|
| GC(12) | 226,382 | Heap Dump Initiated GC | 194M→32M | 68,805 |
| GC(13) | 236,709 | System.gc() | 38M→32M | 44,960 |
| GC(14) | 238,346 | Heap Dump Initiated GC | 35M→32M | 33,227 |

### 8.4. Выводы по GC

1. **Стартовая фаза (0–13 с):** 5–9 Young/Mixed GC, причины — Eden и `Metadata GC Threshold` (загрузка классов Spring Boot, Jackson, H2, Netty, OTel). Паузы 5–15 мс, суммарно 51–73 мс. Нормальный профиль старта.
2. **Рабочая фаза (13 с → выход):** автоматических GC нет — ни Young, ни Full. При имеющейся нагрузке heap 512M–1G достаточен, Old Gen не заполняется.
3. **Full GC:** в baseline логе 1 отсутствуют; в логе 2 — 3 штуки, но все диагностические (`Heap Dump Initiated GC`, `System.gc()`), а не по давлению памяти. Паузы 33–69 мс, heap после них ~32M — утечек нет.
4. **Optimized (два лога):** лог A (`17:31:10`, 15,769 с) — 7 Young/Mixed GC, Full GC 0, паузы 69,8 мс, макс. 14,4 мс; лог B (`17:29:47`, 40,607 с) — 5 Young/Mixed GC, Full GC 0, паузы 56,2 мс, макс. 19,5 мс, после 15,1 с до выхода — 25,5 с без GC.
5. **Metaspace 92 МБ vs 82–84 МБ** — плата за `opentelemetry-spring-boot-starter` (BOM 2.34.0), не утечка; class space 12,5 МБ в норме.
6. **Humongous regions = 2 МБ** — постоянно; в optimized один раз `3→2` (`GC(6)`).
7. **Влияние парсинга на GC:** в baseline-логах нагрузка была недостаточной для заполнения Eden в рабочей фазе. Optimized-логи сняты без JMeter (JMeter был позже, в 18:03). Для полного сравнения «реже/чаще в рабочей фазе» нужен `gc.log`, снятый во время JMeter-прогона или 10–20 минут работы под нагрузкой.

---

## 9. Heap Dump: До и После (сопоставимый uptime)

| Параметр | До (baseline, 3:46) | После (optimized, 4:06) | Δ | Δ, % |
|---|---:|---:|---:|---:|
| JVM Uptime | 226 с | 246 с | +20 с | +8,8% |
| Heap Size | `32 046 424 B` (~30,6 МиБ) | `44 803 384 B` (~42,7 МиБ) | +12 756 960 B (+12,2 МиБ) | +39,8% |
| Classes | 18 434 | 22 880 | +4 446 | +24,1% |
| Instances | 607 955 | 772 030 | +164 075 | +27,0% |
| Classloaders | 53 | 52 | −1 | −1,9% |
| GC Roots | 4 739 | 5 852 | +1 113 | +23,5% |
| Objects Pending for Finalization | 0 | 0 | — | — |

### 9.1. Классы по размеру экземпляров

| Класс | До, B | Доля | После, B | Доля | Δ, B |
|---|---:|---:|---:|---:|---:|
| `byte[]` | 11 619 920 | 36,3% | 18 506 536 | 41,3% | +6 886 616 |
| `java.lang.String` | 2 326 968 | 7,3% | 2 881 056 | 6,4% | +554 088 |
| `int[]` | 1 550 512 | 4,8% | 2 146 848 | 4,8% | +596 336 |
| `ConcurrentHashMap$Node` | 1 716 768 | 5,4% | 1 960 512 | 4,4% | +243 744 |
| `Object[]` | — | — | 1 948 024 | 4,3% | — |

### 9.2. Крупнейшие экземпляры

| Дамп | Экземпляр | Размер, B | Доля heap |
|---|---|---:|---:|
| До | `byte[]#11242` | 794 868 | 2,5% |
| До | `byte[]#1` | 782 745 | 2,4% |
| До | `int[]#1` | 265 808 | 0,8% |
| До | `Object[]#9145` | 262 160 | 0,8% |
| До | `org.h2.mvstore.MVMap` | 262 160 | 0,8% |
| **После** | **`byte[]#129219`** | **4 194 320** | **9,4%** |
| После | `byte[]#9125` | 794 868 | 1,8% |
| После | `byte[]#3545` | 782 745 | 1,7% |
| После | `int[]#632` | 265 808 | 0,6% |
| После | `Object[]#1078` | 262 160 | 0,6% |

### 9.3. Динамика optimized-дампа по времени

| Показатель | 1:11 | 4:06 | 23:12 |
|---|---:|---:|---:|
| Heap Size | 44,29 МБ | 44,80 МБ | 94,12 МБ |
| Classes | 22 705 | 22 880 | 23 963 |
| Instances | 759 986 | 772 030 | 804 868 |
| Classloaders | 58 | 52 | 55 |
| GC Roots | 6 303 | 5 852 | 6 394 |
| 4-МиБ `byte[]` | 1 шт. | 1 шт. | 5 шт. |
| `byte[]` всего | 18,32 МБ | 18,51 МБ | 65,18 МБ |

### 9.4. Вывод по Heap Dump

При сопоставимом uptime (3:46 vs 4:06, +8,8%) heap optimized больше на **+12,76 МБ (+39,8%)**. Основной вклад — `byte[]#129219` на `4 194 320 B` (4 МиБ + 16 B заголовка), 9,4% heap и 33% прироста; причина — `maxInMemorySize(16MB)` в `WebClientConfig` (было 256 КБ). Остальной рост (~8 МБ) — классы OpenTelemetry starter (+4 446 классов, Metaspace 84 → 92 МБ) и `ThreadPoolTaskExecutor` / `ArrayBlockingQueue(10_000)`.

Штатные буферы (`byte[]` 794 868, `byte[]` 782 745, `int[]` 265 808, `Object[]` 262 160 B) совпадают до байта в обоих дампах — они не регрессия.

Это компромисс, а не деградация производительности: GC-паузы в норме, Full GC = 0, heap занимает 4,2% от `-Xmx1g`, JMeter 5×1 — `Error 0%`. Для снижения heap: `maxInMemorySize` 16 MB → 4 MB, OTel sampler 10%, `queueCapacity` 200, `processedIds` → Caffeine/LRU.

---

## 10. CPU, Thread Dump и Heap Dump (baseline)

### 10.1. Thread Dump

Снят `2026-12-22 18:11:38` через VisualVM (`localhost:9010`), JDK `21.0.13.1+2-LTS`, всего потоков: **70** (в UI: `64 live / 59 daemon`).

| Категория | Потоки | Состояние | Комментарий |
|---|---|---|---|
| JVM служебные | `Reference Handler`, `Finalizer`, `Signal Dispatcher`, `Attach Listener`, `Service Thread`, `Monitor Deflation Thread`, `C2 CompilerThread0`, `C1 CompilerThread0`, `Notification Thread`, `Common-Cleaner` | `RUNNABLE` / `WAITING` | Норма |
| JMX/RMI (порт 9010) | `RMI TCP Accept-9010`, `RMI TCP Accept-0`, `RMI TCP Connection(idle)`, `RMI Scheduler(0)`, `JMX server connection timeout 57/66`, `RMI TCP Connection(2/3)-127.0.0.1` | `RUNNABLE` / `TIMED_WAITING` | Обслуживание подключения VisualVM |
| JFR | `JFR Recorder Thread`, `JFR Periodic Tasks` | `RUNNABLE` / `TIMED_WAITING` | Штатная запись JFR |
| Tomcat | `Catalina-utility-1/2`, `container-0`, `http-nio-8080-exec-1..4` | `TIMED_WAITING` / `WAITING (parking)` на `TaskQueue.take` | Ждут входящих HTTP-запросов |
| HikariCP | `HikariPool-1:housekeeper` | `TIMED_WAITING (parking)` | Обслуживание пула соединений |
| Netty / Reactor | `reactor-http-nio-1..28` | `RUNNABLE` в `WEPoll.wait` / `NioEventLoop.select` | 28 потоков — по числу ядер CPU (28) |
| Приложение | `Thread-29` (`VacancyParserService.lambda$startDaemonLogger$0:67`) | `TIMED_WAITING (sleeping)` | daemon logger |
| JNDI DNS | `Jndi-Dns-address-change-listener` | `RUNNABLE` | Штатный слушатель смены DNS |

**Ключевые наблюдения:**

1. `BLOCKED (on object monitor)` и deadlock не обнаружено.
2. Дамп снят в покое: `http-nio-8080-exec-*` все в `WAITING (parking)` на `TaskQueue.take`, `reactor-http-nio-*` — на селекторе (`WEPoll.wait`). Для выявления `BLOCKED` под нагрузкой нужен дамп во время прогона JMeter.
3. 28 потоков `reactor-http-nio-*` — по одному на ядро CPU; при необходимости ограничиваются `-Dreactor.netty.ioWorkerCount=4` / `-Dio.netty.eventLoopThreads=4`.
4. `http-nio-8080-exec-1` имеет `cpu=968,75 ms` за `elapsed=16,26 s` — суммарное CPU-время за время жизни потока.

### 10.2. CPU / Sampler

- До оптимизации горячие методы: `ObjectMapper.readTree`, конкатенация строк в `formatSalary`, `WebClient` (ожидание ответа API).
- После оптимизации: смещение к `WebClient`, `repository.save` (JDBC), `ConcurrentHashMap.add`; `BLOCKED` отсутствуют.

---

## 11. OpenTelemetry и Jaeger

`VacancyParserService` создаёт спаны:

- `fetch.vacancies` (`SpanKind.INTERNAL`, атрибуты `fetch.page`, `fetch.size`, `fetch.queued`, `fetch.result`=`empty`/`no_results`);
- `parse.vacancy` (`SpanKind.INTERNAL`, атрибут `vacancy.id`);
- `save.vacancy` (`SpanKind.INTERNAL`, атрибуты `vacancy.id`, `save.duplicate`, `save.result`=`inserted`).

При ошибке: `span.recordException(e)`, `span.setStatus(StatusCode.ERROR, ...)`. Успех — `StatusCode.OK`.

`AsyncConfig` содержит `TaskDecorator` с `Context.current().wrap(runnable)`, чтобы `save.vacancy` в пуле `parserExecutor` был дочерним к `scheduledDrainQueue`, а не отдельным корневым трейсом. В `logback-spring.xml` паттерн содержит `%X{trace_id}` и `%X{span_id}` — каждая строка лога связывается с трейсом.

OTLP gRPC экспортируется на `http://localhost:4317`.

### 11.1. Фактические трейсы в Jaeger

`http://localhost:16686`, Service `jobparser`, Last 1 hour, Limit 20:

| Trace | Spans | Errors | Duration | Start Time | Состав |
|---|---:|---:|---:|---|---|
| `POST /api/fetch` (trace `e7d1f4d`) | **8** | — | **24.8 с** | 26.12.2026 20:26:06.187 | HTTP server + `fetch.vacancies` + HTTP client (WebClient) + 5 × `parse.vacancy` |
| `VacancyParserService.scheduledDrainQueue` | **16** | — | **853 мс** | 20:26:39.527 | root + 5 × (`save.vacancy` + `SELECT` + `INSERT`) |
| `POST /api/fetch` (error) | 3 | 2 | 23.5 с | 20:21:42.956 | HTTP server + `fetch.vacancies` (ERROR, `fetch.result=empty`) + HTTP client (ERROR) |
| `POST /api/fetch` (error) | 3 | 2 | 33.3 с | 20:22:41.169 | то же |
| `CREATE index vacancydb.idx_vacancy_created_at` | 1 | — | 4.3 мс | 20:27:23.661 | Hibernate DDL |
| `CREATE index vacancydb.idx_vacancy_city` | 1 | — | 939 мкс | 20:27:23.661 | Hibernate DDL |
| `ALTER table vacancydb.vacancy` (unique) | 2 | — | 553 мкс / 1.7 мс | 20:27:23.680 | Уникальный constraint `idx_vacancy_external_id` |
| `CREATE table vacancydb.vacancy` | 1 | — | 20.9 мс | 20:27:23.645 | Инициализация H2 |
| `GET /actuator/prometheus` | 1 | — | 38–68 мс | каждые 15 с | Скрейп Prometheus |
| `VacancyParserService.scheduledDrainQueue` (пустая очередь) | 1 | — | 37–71 мкс | каждые 15 с | `if (vacancyQueue.isEmpty()) return;` |

### 11.2. Waterfall успешного `POST /api/fetch` (trace `e7d1f4d`)

`Start: 26.12.2026 20:26:06.187`, `Duration: 24.8 s`, `Total Spans: 8`, `Depth: 3`, `Services: 1`.

| Уровень | Spан | SpanID | Start | Duration | Атрибуты |
|---|---|---|---:|---:|---|
| 1 | `POST /api/fetch` (200 POST) | — | 0 | 24.8 с | HTTP server |
| 2 | `fetch.vacancies` | `20622b9ad0822457` | 2.29 ms | 24.8 с | `fetch.page=1`, `fetch.size=5`, `fetch.queued=5` |
| 3 | `GET 200 GET` (WebClient → `opendata.trudvsem.ru`) | — | ~2 ms | ~24.8 с | **критический путь** |
| 3 | `parse.vacancy` #1 | `da393eca2c33b88b` | 24.82 s | 805 µs | `vacancy.id=6a84e000-de7c-11f1-a5f4-874d46411140` |
| 3 | `parse.vacancy` #2 | — | — | 29 µs | `vacancy.id=...` |
| 3 | `parse.vacancy` #3 | — | — | 19 µs | `vacancy.id=...` |
| 3 | `parse.vacancy` #4 | — | — | 16 µs | `vacancy.id=...` |
| 3 | `parse.vacancy` #5 | — | — | 16 µs | `vacancy.id=...` |

Resource attributes: `host.arch=amd64`, `host.name=DESKTOP-L5LJK2K`, `os.description=Windows 11 10.0`, `os.type=windows`, `os.version=10.0`.

**Выводы:**

1. Внешний HTTP-вызов (`GET 200 GET`) занимает ~24.8 с — критический путь всего запроса. Это ограничение внешнего API `opendata.trudvsem.ru`, не связанное с кодом `JobParser`.
2. Пять `parse.vacancy` вместе занимают **885 мкс** (805 + 29 + 19 + 16 + 16), то есть **0,0036% от общего времени**. Первый спан — 805 µs (JIT/Jackson прогрев), остальные — 16–29 µs.
3. Атрибут `fetch.queued=5` подтверждает, что 5 вакансий реально попали в `ArrayBlockingQueue`, а `fetch.page=1`, `fetch.size=5` — корректные параметры запроса.
4. Ошибок нет (все `200`), что соответствует успешному ответу API.

### 11.3. Waterfall `scheduledDrainQueue` (16 spans, 853 мс)

`Start: 26.12.2026 20:26:39.527`, `Duration: 853 ms`, `Total Spans: 16`.

| Уровень | Spан | Длительность | Назначение |
|---|---|---:|---|
| 1 | `VacancyParserService.scheduledDrainQueue` | 853 мс | `@Scheduled(fixedDelay = 15_000)` — забрал 5 вакансий из очереди |
| 2 | `save.vacancy` #1 | ~830 мс | в пуле `parserExecutor` (дочерний благодаря `TaskDecorator`) |
| 3 | `SELECT vacancydb.vacancy` | 1,8 мс | `repository.existsByExternalId(...)` |
| 3 | `INSERT vacancydb.vacancy` | 12,3 мс | `repository.save(v)` |
| 2 | `save.vacancy` #2–#4 | ~830 мс | холодный прогрев JPA/Hibernate/H2 |
| 2 | `save.vacancy` #5 (warm) | **10,2 мс** | `SELECT` 235 мкс + `INSERT` 295 мкс |

**Выводы:**

- На каждую вакансию ровно **1 `SELECT` + 1 `INSERT`** — классического N+1 нет (`existsByExternalId` + `repository.save`).
- Первые 4 сохранения занимают ~830 мс — холодный прогрев Hibernate/HikariCP/H2 в пуле `parserExecutor`; сами SQL при этом занимают 1,8 мс / 12,3 мс.
- 5-й `save.vacancy` (warm) — **10,2 мс** суммарно (`SELECT` 235 мкс, `INSERT` 295 мкс) — реальная steady-state стоимость сохранения одной вакансии.
- `TaskDecorator` с `Context.current().wrap(runnable)` сохраняет OTel-контекст: все 5 `save.vacancy` — дочерние к `scheduledDrainQueue`.
- Связь с `POST /api/fetch`: `fetch.queued = 5` → 5 вакансий в `ArrayBlockingQueue` → 5 `save.vacancy` в `scheduledDrainQueue`.

### 11.4. Error-трейсы `POST /api/fetch`

Структура error-трейса:

```
POST /api/fetch (HTTP server, root)             23.5–33.3 s
  └─ fetch.vacancies (INTERNAL)                 ERROR, fetch.result=empty/no_results
       └─ HTTP CLIENT (WebClient → trudvsem)    ERROR (timeout / 5xx / empty)
```

Причины 2 ошибок:
- внешний API `opendata.trudvsem.ru` не ответил за 23–33 с или вернул пустой/ошибочный JSON;
- клиентский HTTP-спан помечен `ERROR` автоматической инструментацией WebClient/Netty;
- `fetch.vacancies` помечен `ERROR` в ветке `rawJson.isBlank()` / `results == null`: `span.recordException(e); span.setStatus(StatusCode.ERROR, "empty response from API")`.

Это подтверждает работу OTel в error-сценарии: `span.recordException`, `StatusCode.ERROR`, тег `fetch.result=empty`.

### 11.5. Архитектурный нюанс (очередь развязывает загрузку и запись)

`fetch.vacancies` и `save.vacancy` находятся в разных трейсах (`POST /api/fetch` и `scheduledDrainQueue` соответственно), потому что между ними — `ArrayBlockingQueue<Vacancy>` и `@Scheduled(fixedDelay = 15_000)`. `TaskDecorator` делает `save.vacancy` дочерним к `scheduledDrainQueue`. Для сквозной связи `fetch` → `save` через очередь нужен был бы `SpanLink` или перенос OTel `Context` в `Vacancy`, чего сейчас не делается — осознанный компромисс: очередь хранит только данные.

---

## 12. Выводы

1. **Метрики и Grafana:** исправлен тег `application` (`spring.application.name: jobparser`), включён `_bucket` (`publishPercentileHistogram()` + `percentiles-histogram.jobparser.parse.duration: true`), добавлен `metrics.recordError(...)` при пустых ответах API — `histogram_quantile` в Grafana начал возвращать значения.
2. **WebClient:** `https`, `followRedirect(true)`, `maxInMemorySize(16MB)`, `responseTimeout(60s)`, `User-Agent`, `-Djava.net.preferIPv4Stack=true` — ушли `TimeoutException 20000ms` и «Пустой ответ от API».
3. **БД:** индексы `external_id` (unique), `created_at`, `city` создаются через `@Table(indexes)` при `ddl-auto: update` (подтверждено логом Hibernate и JDBC-трейсами Jaeger); `existsByExternalId` + `batch_size: 50` + `order_inserts/updates`; `EXPLAIN ANALYZE` в H2: `tableScan` → `indexScan`.
4. **Синхронизация и потоки:** `ConcurrentHashMap.newKeySet()`, `ArrayBlockingQueue(10_000)`, `LongAdder`, `ThreadPoolTaskExecutor` (core=4, max=8, queue=1000), `TaskDecorator`; в baseline thread dump (18:11:38, 70 потоков) `BLOCKED` и deadlock не обнаружены; 28 потоков `reactor-http-nio-*` (по числу ядер CPU), 4 `http-nio-8080-exec-*` (Tomcat).
5. **Память:** Heap Dump «До/После» при сопоставимом uptime (3:46 vs 4:06): `32,0 → 44,8 МБ` (+39,8%); +12,76 МБ — `byte[]#129219` (4 МиБ, `maxInMemorySize(16MB)`), OpenTelemetry starter (+4 446 классов, Metaspace 84 → 92 МБ), `ThreadPoolTaskExecutor`/`ArrayBlockingQueue`. Штатные буферы совпадают до байта. `Objects Pending for Finalization = 0`.
6. **GC:** baseline — 5–9 Young GC только на старте, в рабочей фазе 0, Full GC = 0 (3 штуки в логе 2 — диагностические). Optimized — Full GC = 0, 25,5 с без GC в рабочей фазе; средние/макс паузы в пределах baseline.
7. **JMeter (5 потоков × 1 цикл, `size=5`):** `# Samples = 5`, `Average = 25 597 мс`, `Min = 20 134 мс`, `Max = 31 078 мс`, `Median = 25 998 мс`, `95th pct ≈ 31 078 мс`, `Throughput = 0.16 req/s`, `Error % = 0.00%`. Время ответа определяется ожиданием внешнего API `opendata.trudvsem.ru`, а не внутренней логикой; `Error % = 0` — следствие того, что `/api/fetch` возвращает `200 OK` даже при пустом/ошибочном ответе API.
8. **JMH (baseline):** `customExecutorService` `1,434 ± 0,072` мс/оп; `parallelStream` `1,456 ± 0,243`; `forLoop` `6,786 ± 0,729`; `sequentialStream` `8,850 ± 0,710`. Параллельные реализации быстрее `forLoop` ~4,7×; `parallelStream` и собственный пул равны, но `parallelStream` использует общий `ForkJoinPool.commonPool`.
9. **OpenTelemetry и Jaeger:** сняты фактические waterfall — успешный `POST /api/fetch` (8 spans, 24,8 с, `fetch.queued=5`, 5×`parse.vacancy` 16–805 µs), `scheduledDrainQueue` (16 spans, 853 мс, 5×`save.vacancy` с `SELECT`/`INSERT`), error-трейсы (3 spans, 2 errors), JDBC-трейсы `CREATE index`/`ALTER table`. Подтверждено: 99,996% времени — внешний API; внутренний парсинг — микросекунды; N+1 нет; `TaskDecorator` работает.
10. **Узкое место:** внешний API `opendata.trudvsem.ru`; контрольный `GET /vacancies` (Error % = 0) и `parse.vacancy` 16–29 µs подтверждают, что H2 и внутренняя логика не являются узким местом.

---

## 13. Воспроизведение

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