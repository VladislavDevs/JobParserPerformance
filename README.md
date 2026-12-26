# JobParser: исследование производительности

Итоговая работа по дисциплине «Управление производительностью приложений».

Проект — парсер вакансий с открытого API «Работа России» (`opendata.trudvsem.ru`). Приложение собирает `externalId`, название, компанию, зарплату, город, дату публикации и требования, сохраняет их в H2 и отдаёт через веб-эндпоинты. В работе добавлены Micrometer-метрики, Prometheus и Grafana, нагрузочное тестирование JMeter, микробенчмарки JMH, профилирование VisualVM, анализ GC-логов и распределённый трейсинг OpenTelemetry + Jaeger. Исследование сравнивает контрольный (baseline) и оптимизированный режимы работы сервиса.

## Быстрая проверка

1. Установите JDK 21. Команда `java -version` должна показывать версию 21.
2. Откройте проект в IntelliJ IDEA как Maven-проект и загрузите зависимости из `pom.xml`.
3. Запустите главный класс `Main` (кнопка Run). Приложение поднимется на `http://localhost:8080`, база — H2 in-memory (`jdbc:h2:mem:vacancydb`).
4. Выполните автоматический сбор вакансий:

```powershell
Invoke-RestMethod -Uri "http://localhost:8080/api/fetch?page=0&size=50" -Method Post
```

5. Через 15 секунд планировщик заберёт вакансии из очереди и сохранит их в H2. Проверьте: `http://localhost:8080/vacancies`.
6. Остановите приложение кнопкой Stop в IDEA.

База in-memory: данные живут до перезапуска процесса. Повторный сбор не создаёт дублей — проверка идёт по уникальному индексу `external_id`.

Публичный API `opendata.trudvsem.ru` нестабилен: возможны таймауты и пустые ответы (403, 429, 5xx). Такие случаи видны в Grafana (`jobparser_parse_error_total`) и в error-трейсах Jaeger; эндпоинт `/api/fetch` при этом всё равно возвращает `200 OK`.

## Состав репозитория

- Отчёт с результатами и объяснением настроек (`REPORT.md`).
- Презентация к защите.
- Артефакты JMeter: `jobparser-test.jmx`, `results-5.jtl`, HTML-отчёт `jmeter-report-5/index.html`.
- Код микробенчмарков JMH (`JmhRunner`, запускается из Maven).
- Скриншоты Grafana, Jaeger и VisualVM — в папке со скриншотами отчёта.

## Как устроен проект

Выделены два bounded context:

| Контекст | Задача | Компоненты |
|---|---|---|
| **Ingestion / Extraction** | Вызов API trudvsem, очередь, дедупликация, метрики и спаны загрузки и парсинга | `WebClientConfig`, `fetchAndQueueVacancies`, `ArrayBlockingQueue(10_000)`, `ConcurrentHashMap.newKeySet()`, `ParserMetrics`, спаны `fetch.vacancies` / `parse.vacancy` |
| **Catalog / Storage** | JPA-сущность, H2, `/vacancies`, `/api/parse`, индексы, транзакции | `Vacancy`, `VacancyRepository`, `saveVacancy`, спан `save.vacancy`, `@Table(indexes)` |

Контексты общаются через DTO/сущность `Vacancy` и ограниченную очередь — прямых вызовов storage-слоя из ingestion нет.

Поток данных: `fetchAndQueueVacancies` наполняет `ArrayBlockingQueue<Vacancy>` ёмкостью 10 000 → `@Scheduled(fixedDelay = 15_000)` забирает пачку до 100 элементов → `ThreadPoolTaskExecutor` (`core=4`, `max=8`, `queue=1000`, префикс `parser-`) → `saveVacancy`. При переполнении очереди вакансия отклоняется с предупреждением, а `externalId` удаляется из `processedIds`, чтобы данные не терялись навсегда. `TaskDecorator` с `Context.current().wrap(runnable)` пробрасывает OTel-контекст в пул, поэтому `save.vacancy` становится дочерним к `scheduledDrainQueue`.

В коде нет `synchronized`-методов с I/O: `repository.save(...)` и `WebClient` вызываются вне критических секций. Счётчик сохранённых записей — `LongAdder`.

## Проверка через HTTP

Команды в PowerShell после запуска приложения.

Автоматический сбор:

```powershell
Invoke-RestMethod -Uri "http://localhost:8080/api/fetch?page=0&size=50" -Method Post
```

Ручное добавление одной вакансии по ID:

```powershell
Invoke-RestMethod -Uri "http://localhost:8080/api/parse" -Method Post -ContentType "application/json" -Body '{"companyCode":"1027700404797","vacancyId":"46a78055-70b5-11f1-ab59-9f54fcecbcef"}'
```

| Адрес | Что вернёт |
|---|---|
| `POST /api/fetch?page=0&size=50` | Загружает страницу вакансий из API trudvsem и ставит в очередь |
| `POST /api/parse` | Ручной разбор одной вакансии по `companyCode` и `vacancyId` |
| `GET /vacancies` | Список сохранённых вакансий из H2 |
| `GET /actuator/health` | Статус приложения и H2 |
| `GET /actuator/info` | Сведения о работе |
| `GET /actuator/metrics` | Список метрик Micrometer |
| `GET /actuator/metrics/http.server.requests` | Статистика HTTP-запросов |
| `GET /actuator/threaddump` | Снимок потоков |
| `GET /actuator/prometheus` | Метрики в формате Prometheus |
| `GET /h2-console` | Консоль H2 (URL `jdbc:h2:mem:vacancydb`, пользователь `sa`) |

## Метрики и мониторинг

Метрики доступны сразу после запуска; список адресов Actuator — в таблице выше. Кастомные метрики:

| Метрика Micrometer | В Prometheus | Смысл |
|---|---|---|
| `jobparser.parse.duration` | `jobparser_parse_duration_seconds_bucket` / `_count` / `_sum` | Timer с `publishPercentileHistogram()` и перцентилями 0.5/0.95/0.99 — время разбора и сохранения вакансии |
| `jobparser.parse.success` | `jobparser_parse_success_total` | Число успешных разборов |
| `jobparser.parse.error` | `jobparser_parse_error_total` | Число ошибок: пустой ответ API, отсутствие `results`, ошибки сохранения |
| `jobparser.records.saved` | `jobparser_records_saved_total` | Число записей, реально попавших в БД после commit |
| `http.server.requests` | `http_server_requests_seconds_*` | Стандартная метрика Spring Boot по HTTP |
| `jvm.gc.*`, `jvm.memory.*`, `process.cpu.usage` | — | Память, сборка мусора, загрузка CPU |

URL, UUID и длинные строки не используются как метки метрик — количество временных рядов ограничено. Тег `service="jobparser"` задаётся в `ParserMetrics`.

### Запуск мониторинга

Prometheus скрейпит `/actuator/prometheus` каждые 15 секунд. Jaeger принимает трейсы по OTLP gRPC на `http://localhost:4317`:

```powershell
# Jaeger (Windows exe, v2)
.\jaeger.exe

# либо Docker:
docker run --rm -p 16686:16686 -p 4317:4317 jaegertracing/all-in-one:latest
```

Откройте:

- `http://localhost:3000` — дашборд Grafana;
- `http://localhost:9090/targets` — состояние сбора метрик Prometheus;
- `http://localhost:16686` — Jaeger (Service `jobparser`).

Ключевые запросы дашборда:

| Панель | PromQL |
|---|---|
| Throughput парсинга | `rate(jobparser_parse_success_total[1m])` |
| Latency P95 | `histogram_quantile(0.95, rate(jobparser_parse_duration_seconds_bucket[5m]))` |
| Latency P50 | `histogram_quantile(0.50, rate(jobparser_parse_duration_seconds_bucket[5m]))` |
| Ошибки | `rate(jobparser_parse_error_total[1m])` |
| Записи в БД | `rate(jobparser_records_saved_total[1m])` |
| HTTP по URI | `sum by (uri) (rate(http_server_requests_seconds_count[1m]))` |
| CPU / Heap / GC | `process_cpu_usage`, `jvm_memory_used_bytes{area="heap"}`, `rate(jvm_gc_pause_seconds_count[1m])` |

В логах каждой строки есть `%X{trace_id}` и `%X{span_id}` — запись лога связывается с трассой.

## Повтор нагрузки и сравнение режимов

Нагрузочный прогон — JMeter CLI (5 потоков, Ramp-up 2 с, 1 цикл, `POST /api/fetch?page=0&size=5`):

```powershell
cd C:\Tools\apache-jmeter-5.6.3\bin
.\jmeter.bat -n -t C:\temp\jobparser-test.jmx -l C:\temp\results-5.jtl -e -o C:\temp\jmeter-report-5

# Если HTML-отчёт не сгенерировался — пересобрать из .jtl
.\jmeter.bat -g C:\temp\results-5.jtl -o C:\temp\jmeter-report-5
```

Прогон 50×20 (`size=50`) не выполнялся: 1000 параллельных обращений к внешнему API дают массовые таймауты и искажают замер внутренней производительности. Сравнение «до/после» подтверждено не JMeter, а прямыми измерениями: `EXPLAIN ANALYZE` в H2, Hibernate-статистика, JMH, GC-логи и heap dump (подробности — в `REPORT.md`, глава «Сравнение До и После оптимизации»).

Для JMH:

```
Maven → Lifecycle → test-compile → запуск JmhRunner.main()
```

Параметры: JMH 1.37, `@BenchmarkMode(Mode.AverageTime)`, 3 warmup, 5 measurement, 1 fork, 50 000 синтетических вакансий, результат потребляется `Blackhole`. Бенчмарк сравнивает `customExecutorService`, `parallelStream`, `forLoop` и `sequentialStream`. В приложении используется собственный ограниченный пул, а не общий `ForkJoinPool.commonPool`.

## VisualVM, потоки и память

Подключение по JMX: `File → Add JMX Connection → localhost:9010` (галку Use SSL снять).

VM options для запуска (IDEA или `java`):

```
-Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.port=9010 -Dcom.sun.management.jmxremote.rmi.port=9010 -Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.ssl=false -Djava.rmi.server.hostname=localhost -Djava.net.preferIPv4Stack=true -Xlog:gc*:file=gc.log:time,uptime,level,tags:filecount=5,filesize=10m -Xms512m -Xmx1g
```

Снимки процессов можно получить и средствами JDK:

```
jcmd -l
jcmd PID Thread.print -l > threads.txt
jcmd PID GC.class_histogram > histogram.txt
jcmd PID GC.heap_dump catalog.hprof
```

Порядок работы в VisualVM: выбрать PID, открыть Monitor и Sampler, сравнить CPU и память под нагрузкой; снять thread dump (проверка `BLOCKED` и deadlock) и heap dump (File → Load в VisualVM). Паузы GC анализируются по `gc.log` (GCViewer или Grafana).

## Где лежат настройки

- `application.yml` — H2, Actuator, `spring.application.name: jobparser`, гистограммы метрик (`percentiles-histogram`), настройка WebClient.
- `WebClientConfig` — таймаут 60 с, HTTPS, редиректы, `maxInMemorySize(16MB)`, `User-Agent`.
- `Vacancy` — индексы `external_id` (unique), `created_at`, `city` через `@Table(indexes)`.
- `AsyncConfig` — пул `parser-` и `TaskDecorator` с OTel-контекстом.
- `ParserMetrics` — таймер и счётчики.