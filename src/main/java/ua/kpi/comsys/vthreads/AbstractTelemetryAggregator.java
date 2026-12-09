package ua.kpi.comsys.vthreads;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

public abstract class AbstractTelemetryAggregator implements NetworkTelemetryAggregator {

    protected static final List<String> REPLICA_NODES = List.of(
            "Replica-A", "Replica-B", "Replica-C"
    );

    private final int minDelayMs;
    private final int maxDelayMs;

    protected AbstractTelemetryAggregator(int minDelayMs, int maxDelayMs) {
        if (minDelayMs < 0 || maxDelayMs < minDelayMs) {
            throw new IllegalArgumentException("Invalid delay bounds");
        }
        this.minDelayMs = minDelayMs;
        this.maxDelayMs = maxDelayMs;
    }

    protected void validateQuery(SensorQuery query) {
        if (query == null) {
            throw new IllegalArgumentException("SensorQuery cannot be null");
        }
        query.validate();
    }

    protected SensorPing queryReplica(SensorQuery query, String replicaNode) throws InterruptedException {
        int delay = (minDelayMs == maxDelayMs)
                ? minDelayMs
                : ThreadLocalRandom.current().nextInt(minDelayMs, maxDelayMs + 1);
        Thread.sleep(delay);

        double value = generateMetricValue(query.metricType());
        return new SensorPing(query.deviceId(), replicaNode, value, Instant.now());
    }

    private double generateMetricValue(String metricType) {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        return switch (metricType) {
            case "TEMPERATURE" -> rnd.nextDouble(-40.0, 85.0);
            case "HUMIDITY" -> rnd.nextDouble(0.0, 100.0);
            case "PRESSURE" -> rnd.nextDouble(900.0, 1100.0);
            case "VOLTAGE" -> rnd.nextDouble(3.0, 24.0);
            default -> throw new IllegalArgumentException("Unsupported metricType: " + metricType);
        };
    }
}