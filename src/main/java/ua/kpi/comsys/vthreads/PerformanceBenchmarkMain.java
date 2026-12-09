package ua.kpi.comsys.vthreads;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Supplier;

public class PerformanceBenchmarkMain {

    private static final int WARMUP_REQUESTS = 1_000;
    private static final int BENCHMARK_REQUESTS = 10_000;

    private record BenchmarkMetrics(
            String modelName,
            long totalTimeMs,
            double throughputOpsPerSec,
            double p50Ms,
            double p95Ms,
            double p99Ms,
            int peakPlatformThreads,
            long heapUsedMb
    ) {
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== IoT Telemetry Aggregator Benchmark (Java " + Runtime.version() + ") ===");
        System.out.printf("Warmup: %d requests | Execution: %d concurrent requests%n%n",
                WARMUP_REQUESTS, BENCHMARK_REQUESTS);

        List<BenchmarkMetrics> results = List.of(
                runScenario("ThreadPoolExecutor (10 threads)", ThreadPoolTelemetryAggregator::new),
                runScenario("CompletableFuture (CachedPool)", CompletableFutureTelemetryAggregator::new),
                runScenario("Virtual Threads (Per-Task)", VirtualThreadTelemetryAggregator::new)
        );

        printSummaryTable(results);
    }

    private static BenchmarkMetrics runScenario(
            String name,
            Supplier<NetworkTelemetryAggregator> factory
    ) throws Exception {
        System.out.println(">>> Running scenario: " + name + " ...");
        SensorQuery sampleQuery = new SensorQuery("DEV-IOT01", "TEMPERATURE");

        try (NetworkTelemetryAggregator warmupAggregator = factory.get()) {
            executeBatch(warmupAggregator, sampleQuery, WARMUP_REQUESTS);
        }

        System.gc();
        Thread.sleep(200);

        ThreadMXBean threadBean = ManagementFactory.getThreadMXBean();
        threadBean.resetPeakThreadCount();

        long[] latenciesNs;
        long totalStartNs = System.nanoTime();
        try (NetworkTelemetryAggregator aggregator = factory.get()) {
            latenciesNs = executeBatch(aggregator, sampleQuery, BENCHMARK_REQUESTS);
        }
        long totalDurationNs = System.nanoTime() - totalStartNs;

        int peakThreads = threadBean.getPeakThreadCount();
        long heapUsedMb = (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / (1024 * 1024);

        Arrays.sort(latenciesNs);
        double totalTimeMs = totalDurationNs / 1_000_000.0;
        double throughput = BENCHMARK_REQUESTS / (totalDurationNs / 1_000_000_000.0);
        double p50 = percentileMs(latenciesNs, 0.50);
        double p95 = percentileMs(latenciesNs, 0.95);
        double p99 = percentileMs(latenciesNs, 0.99);

        BenchmarkMetrics metrics = new BenchmarkMetrics(
                name,
                Math.round(totalTimeMs),
                throughput,
                p50,
                p95,
                p99,
                peakThreads,
                heapUsedMb
        );

        System.out.printf(Locale.US,
                "Done [%s]: Total=%d ms | Throughput=%.2f ops/s | p50=%.2f ms, p95=%.2f ms, p99=%.2f ms | PeakThreads=%d | Heap=%d MB%n%n",
                metrics.modelName(), metrics.totalTimeMs(), metrics.throughputOpsPerSec(),
                metrics.p50Ms(), metrics.p95Ms(), metrics.p99Ms(),
                metrics.peakPlatformThreads(), metrics.heapUsedMb()
        );

        return metrics;
    }

    private static long[] executeBatch(
            NetworkTelemetryAggregator aggregator,
            SensorQuery query,
            int requestCount
    ) throws Exception {
        long[] latenciesNs = new long[requestCount];

        try (ExecutorService clientDriver = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<Void>> calls = new ArrayList<>(requestCount);
            for (int i = 0; i < requestCount; i++) {
                final int idx = i;
                calls.add(() -> {
                    long t0 = System.nanoTime();
                    TelemetryReport report = aggregator.fetchFastestMetric(query);
                    if (report == null || report.fastestPing() == null) {
                        throw new IllegalStateException("Empty report");
                    }
                    latenciesNs[idx] = System.nanoTime() - t0;
                    return null;
                });
            }

            List<Future<Void>> futures = clientDriver.invokeAll(calls);
            for (Future<Void> f : futures) {
                f.get();
            }
        }

        return latenciesNs;
    }

    private static double percentileMs(long[] sortedNs, double quantile) {
        int index = Math.min(sortedNs.length - 1, (int) Math.ceil(quantile * sortedNs.length) - 1);
        return sortedNs[Math.max(0, index)] / 1_000_000.0;
    }

    private static void printSummaryTable(List<BenchmarkMetrics> results) {
        System.out.printf("%-32s | %-10s | %-14s | %-9s | %-9s | %-9s | %-12s | %-8s%n",
                "Implementation", "Total (ms)", "Throughput", "p50 (ms)", "p95 (ms)", "p99 (ms)", "Peak Threads", "Heap MB");
        System.out.println(" ");
        for (BenchmarkMetrics m : results) {
            System.out.printf(Locale.US,
                    "%-32s | %-10d | %-10.2f op/s | %-9.2f | %-9.2f | %-9.2f | %-12d | %-8d%n",
                    m.modelName(), m.totalTimeMs(), m.throughputOpsPerSec(),
                    m.p50Ms(), m.p95Ms(), m.p99Ms(), m.peakPlatformThreads(), m.heapUsedMb());
        }
    }
}