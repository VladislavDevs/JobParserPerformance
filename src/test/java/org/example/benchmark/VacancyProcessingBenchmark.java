package org.example.benchmark;

import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;

import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(1)
@State(Scope.Benchmark)
public class VacancyProcessingBenchmark {

    private List<RawVacancy> vacancies;
    private ExecutorService executor;
    private int threads;

    @Setup(Level.Trial)
    public void setup() {
        threads = Runtime.getRuntime().availableProcessors();
        executor = Executors.newFixedThreadPool(threads);

        vacancies = new ArrayList<>(50_000);
        for (int i = 0; i < 50_000; i++) {
            vacancies.add(new RawVacancy(
                    "id-" + i,
                    (i % 10 == 0) ? "" : "Java Developer " + i,   // часть пустых title
                    (i % 5 == 0) ? "" : "Москва",
                    (i % 3 == 0) ? null : "100000",
                    (i % 7 == 0) ? null : "200000"
            ));
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        executor.shutdownNow();
    }

    /** Классический for */
    @Benchmark
    public List<ProcessedVacancy> forLoop() {
        List<ProcessedVacancy> result = new ArrayList<>();
        Set<String> seen = new HashSet<>();

        for (RawVacancy v : vacancies) {
            if (v.title() == null || v.title().isBlank()) continue;
            if (!seen.add(v.id())) continue;

            String salary = formatSalary(v.salaryFrom(), v.salaryTo());
            result.add(new ProcessedVacancy(
                    v.id(),
                    v.title().trim(),
                    v.city() == null ? "" : v.city().toUpperCase(),
                    salary
            ));
        }
        return result;
    }

    /** Последовательный Stream */
    @Benchmark
    public List<ProcessedVacancy> sequentialStream() {
        Set<String> seen = new HashSet<>();

        return vacancies.stream()
                .filter(v -> v.title() != null && !v.title().isBlank())
                .filter(v -> seen.add(v.id()))
                .map(v -> new ProcessedVacancy(
                        v.id(),
                        v.title().trim(),
                        v.city() == null ? "" : v.city().toUpperCase(),
                        formatSalary(v.salaryFrom(), v.salaryTo())
                ))
                .collect(Collectors.toList());
    }

    /** parallelStream (общий ForkJoinPool.commonPool) */
    @Benchmark
    public List<ProcessedVacancy> parallelStream() {
        // Внимание: для потокобезопасной дедупликации используем ConcurrentHashMap.newKeySet()
        Set<String> seen = ConcurrentHashMap.newKeySet();

        return vacancies.parallelStream()
                .filter(v -> v.title() != null && !v.title().isBlank())
                .filter(v -> seen.add(v.id()))
                .map(v -> new ProcessedVacancy(
                        v.id(),
                        v.title().trim(),
                        v.city() == null ? "" : v.city().toUpperCase(),
                        formatSalary(v.salaryFrom(), v.salaryTo())
                ))
                .collect(Collectors.toList());
    }

    /** Пользовательский ExecutorService: разбиваем список на чанки */
    @Benchmark
    public List<ProcessedVacancy> customExecutorService(Blackhole bh) throws Exception {
        int chunkSize = (vacancies.size() + threads - 1) / threads;
        List<Callable<List<ProcessedVacancy>>> tasks = new ArrayList<>();

        for (int start = 0; start < vacancies.size(); start += chunkSize) {
            int end = Math.min(start + chunkSize, vacancies.size());
            List<RawVacancy> chunk = vacancies.subList(start, end);

            tasks.add(() -> {
                List<ProcessedVacancy> local = new ArrayList<>();
                Set<String> seen = new HashSet<>();

                for (RawVacancy v : chunk) {
                    if (v.title() == null || v.title().isBlank()) continue;
                    if (!seen.add(v.id())) continue;

                    local.add(new ProcessedVacancy(
                            v.id(),
                            v.title().trim(),
                            v.city() == null ? "" : v.city().toUpperCase(),
                            formatSalary(v.salaryFrom(), v.salaryTo())
                    ));
                }
                return local;
            });
        }

        List<Future<List<ProcessedVacancy>>> futures = executor.invokeAll(tasks);
        List<ProcessedVacancy> result = new ArrayList<>(vacancies.size());

        for (Future<List<ProcessedVacancy>> f : futures) {
            List<ProcessedVacancy> part = f.get();
            bh.consume(part);
            result.addAll(part);
        }
        return result;
    }

    private static String formatSalary(String from, String to) {
        if ((from == null || from.isBlank()) && (to == null || to.isBlank())) {
            return "не указана";
        }
        if (from != null && !from.isBlank() && to != null && !to.isBlank()) {
            return from + " – " + to + " RUR";
        }
        return from != null && !from.isBlank()
                ? "от " + from + " RUR"
                : "до " + to + " RUR";
    }

    public record RawVacancy(String id, String title, String city, String salaryFrom, String salaryTo) {}
    public record ProcessedVacancy(String id, String title, String city, String salary) {}
}
