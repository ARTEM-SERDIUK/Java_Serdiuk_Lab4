package ua.kpi.comsys.vthreads;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class CompletableFutureTelemetryAggregator extends AbstractTelemetryAggregator {

    private final ExecutorService executor;

    public CompletableFutureTelemetryAggregator() {
        this(100, 600);
    }

    public CompletableFutureTelemetryAggregator(int minDelayMs, int maxDelayMs) {
        super(minDelayMs, maxDelayMs);
        this.executor = Executors.newCachedThreadPool();
    }

    @Override
    public TelemetryReport fetchFastestMetric(SensorQuery query) {
        validateQuery(query);
        long startNs = System.nanoTime();

        List<Future<SensorPing>> runningTasks = new ArrayList<>(REPLICA_NODES.size());
        List<CompletableFuture<SensorPing>> futures = new ArrayList<>(REPLICA_NODES.size());

        try {
            for (String replica : REPLICA_NODES) {
                CompletableFuture<SensorPing> cf = new CompletableFuture<>();
                AtomicReference<Future<?>> workerRef = new AtomicReference<>();

                Future<?> worker = executor.submit(() -> {
                    try {
                        SensorPing ping = queryReplica(query, replica);
                        cf.complete(ping);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        cf.cancel(true);
                    } catch (Throwable t) {
                        cf.completeExceptionally(t);
                    }
                });

                workerRef.set(worker);
                cf.whenComplete((_, ex) -> {
                    if (ex != null && workerRef.get() != null) {
                        workerRef.get().cancel(true);
                    }
                });

                @SuppressWarnings("unchecked")
                Future<SensorPing> typedWorker = (Future<SensorPing>) worker;
                runningTasks.add(typedWorker);
                futures.add(cf);
            }

            CompletableFuture<Object> fastestFuture = CompletableFuture.anyOf(
                    futures.toArray(new CompletableFuture[0])
            );

            SensorPing fastest = (SensorPing) fastestFuture.join();
            long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
            return TelemetryReport.of(query, fastest, latencyMs);
        } catch (CompletionException e) {
            throw new IllegalStateException("Replica query failed", e.getCause());
        } finally {
            for (CompletableFuture<SensorPing> cf : futures) {
                cf.cancel(true);
            }
            for (Future<SensorPing> task : runningTasks) {
                task.cancel(true);
            }
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}