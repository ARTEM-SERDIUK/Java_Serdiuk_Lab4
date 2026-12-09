package ua.kpi.comsys.vthreads;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public class ThreadPoolTelemetryAggregator extends AbstractTelemetryAggregator {

    private final ThreadPoolExecutor executor;

    public ThreadPoolTelemetryAggregator() {
        this(10, 100, 600);
    }

    public ThreadPoolTelemetryAggregator(int poolSize, int minDelayMs, int maxDelayMs) {
        super(minDelayMs, maxDelayMs);
        this.executor = new ThreadPoolExecutor(
                poolSize,
                poolSize,
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>()
        );
    }

    @Override
    public TelemetryReport fetchFastestMetric(SensorQuery query) {
        validateQuery(query);
        long startNs = System.nanoTime();

        ExecutorCompletionService<SensorPing> completionService = new ExecutorCompletionService<>(executor);
        List<Future<SensorPing>> futures = new ArrayList<>(REPLICA_NODES.size());

        try {
            for (String replica : REPLICA_NODES) {
                Callable<SensorPing> task = () -> queryReplica(query, replica);
                futures.add(completionService.submit(task));
            }

            SensorPing fastest = null;
            Throwable lastError = null;

            for (int i = 0; i < futures.size(); i++) {
                try {
                    fastest = completionService.take().get();
                    break;
                } catch (ExecutionException e) {
                    lastError = e.getCause();
                }
            }

            if (fastest == null) {
                throw new IllegalStateException("All replicas failed to respond", lastError);
            }

            long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
            return TelemetryReport.of(query, fastest, latencyMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Telemetry aggregation interrupted", e);
        } finally {
            for (Future<SensorPing> future : futures) {
                future.cancel(true);
            }
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}