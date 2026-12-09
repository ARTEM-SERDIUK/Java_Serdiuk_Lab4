package ua.kpi.comsys.vthreads;

public interface NetworkTelemetryAggregator extends AutoCloseable {
    TelemetryReport fetchFastestMetric(SensorQuery query);

    @Override
    default void close() {
    }
}