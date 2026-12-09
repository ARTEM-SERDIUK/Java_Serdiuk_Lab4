package ua.kpi.comsys.vthreads;

import java.util.Set;
import java.util.regex.Pattern;

public record SensorQuery(String deviceId, String metricType) {

    private static final Pattern DEVICE_ID_PATTERN = Pattern.compile("^DEV-[A-Z0-9]{4,8}$");
    private static final Set<String> ALLOWED_METRICS = Set.of(
            "TEMPERATURE", "HUMIDITY", "PRESSURE", "VOLTAGE"
    );

    public void validate() {
        if (deviceId == null || !DEVICE_ID_PATTERN.matcher(deviceId).matches()) {
            throw new IllegalArgumentException(
                    "Invalid deviceId: expected pattern DEV-[A-Z0-9]{4,8}, got: " + deviceId
            );
        }
        if (metricType == null || !ALLOWED_METRICS.contains(metricType)) {
            throw new IllegalArgumentException(
                    "Invalid metricType: expected one of " + ALLOWED_METRICS + ", got: " + metricType
            );
        }
    }
}