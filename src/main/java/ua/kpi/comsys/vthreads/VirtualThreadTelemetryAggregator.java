package ua.kpi.comsys.vthreads;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class VirtualThreadTelemetryAggregator extends AbstractTelemetryAggregator {

    public VirtualThreadTelemetryAggregator() {
        this(100, 600);
    }

    public VirtualThreadTelemetryAggregator(int minDelayMs, int maxDelayMs) {
        super(minDelayMs, maxDelayMs);
    }

    @Override
    public TelemetryReport fetchFastestMetric(SensorQuery query) {
        validateQuery(query);
        long startNs = System.nanoTime();

        try (ExecutorService vExecutor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<SensorPing>> tasks = REPLICA_NODES.stream()
                    .<Callable<SensorPing>>map(replica -> () -> queryReplica(query, replica))
                    .toList();

            SensorPing fastest = vExecutor.invokeAny(tasks);
            long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
            return TelemetryReport.of(query, fastest, latencyMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Virtual thread aggregation interrupted", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("All replicas failed to respond", e.getCause());
        }
    }
}