package ua.kpi.comsys.vthreads;

import java.util.UUID;

public record TelemetryReport(
        String traceId,
        SensorQuery query,
        SensorPing fastestPing,
        long totalLatencyMs
) {
    public static TelemetryReport of(SensorQuery query, SensorPing fastestPing, long totalLatencyMs) {
        return new TelemetryReport(
                "TRACE-IOT-" + UUID.randomUUID(),
                query,
                fastestPing,
                totalLatencyMs
        );
    }
}