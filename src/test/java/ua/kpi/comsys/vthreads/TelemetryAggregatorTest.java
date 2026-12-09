package ua.kpi.comsys.vthreads;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class TelemetryAggregatorTest {

    private List<NetworkTelemetryAggregator> createAllImplementations(int minDelayMs, int maxDelayMs) {
        return List.of(
                new ThreadPoolTelemetryAggregator(6, minDelayMs, maxDelayMs),
                new CompletableFutureTelemetryAggregator(minDelayMs, maxDelayMs),
                new VirtualThreadTelemetryAggregator(minDelayMs, maxDelayMs)
        );
    }

    @Test
    void shouldValidateSensorQueryAcrossAllImplementations() {
        for (NetworkTelemetryAggregator aggregator : createAllImplementations(10, 20)) {
            try (aggregator) {
                assertThrows(IllegalArgumentException.class, () -> aggregator.fetchFastestMetric(null));
                assertThrows(IllegalArgumentException.class,
                        () -> aggregator.fetchFastestMetric(new SensorQuery(null, "TEMPERATURE")));
                assertThrows(IllegalArgumentException.class,
                        () -> aggregator.fetchFastestMetric(new SensorQuery("BAD-12", "TEMPERATURE")));
                assertThrows(IllegalArgumentException.class,
                        () -> aggregator.fetchFastestMetric(new SensorQuery("dev-iot01", "TEMPERATURE")));
                assertThrows(IllegalArgumentException.class,
                        () -> aggregator.fetchFastestMetric(new SensorQuery("DEV-IOT01", "UNKNOWN")));
            }
        }
    }

    @Test
    @Timeout(value = 3, unit = TimeUnit.SECONDS)
    void shouldReturnValidReportWithFastestPingAndProperBounds() {
        SensorQuery query = new SensorQuery("DEV-SENSOR99", "VOLTAGE");

        for (NetworkTelemetryAggregator aggregator : createAllImplementations(20, 60)) {
            try (aggregator) {
                TelemetryReport report = aggregator.fetchFastestMetric(query);

                assertNotNull(report);
                assertTrue(report.traceId().startsWith("TRACE-IOT-"));
                assertEquals(query, report.query());
                assertNotNull(report.fastestPing());
                assertEquals("DEV-SENSOR99", report.fastestPing().deviceId());
                assertTrue(List.of("Replica-A", "Replica-B", "Replica-C")
                        .contains(report.fastestPing().replicaNode()));

                double val = report.fastestPing().metricValue();
                assertTrue(val >= 3.0 && val <= 24.0, "Voltage out of range: " + val);
            }
        }
    }

    @Test
    @Timeout(value = 2, unit = TimeUnit.SECONDS)
    void shouldCancelSlowerReplicasImmediatelyAfterFirstResponse() throws Exception {
        AtomicInteger completedCount = new AtomicInteger(0);
        AtomicInteger cancelledCount = new AtomicInteger(0);

        class InstrumentedVirtualAggregator extends VirtualThreadTelemetryAggregator {
            InstrumentedVirtualAggregator() {
                super(10, 10);
            }

            @Override
            protected SensorPing queryReplica(SensorQuery query, String replicaNode) throws InterruptedException {
                try {
                    if ("Replica-A".equals(replicaNode)) {
                        Thread.sleep(20);
                    } else {
                        Thread.sleep(5_000);
                    }
                    completedCount.incrementAndGet();
                    return super.queryReplica(query, replicaNode);
                } catch (InterruptedException e) {
                    cancelledCount.incrementAndGet();
                    throw e;
                }
            }
        }

        try (NetworkTelemetryAggregator aggregator = new InstrumentedVirtualAggregator()) {
            TelemetryReport report = aggregator.fetchFastestMetric(new SensorQuery("DEV-IOT01", "PRESSURE"));
            assertEquals("Replica-A", report.fastestPing().replicaNode());
            assertEquals(1, completedCount.get());

            Thread.sleep(50);
            assertEquals(2, cancelledCount.get());
        }
    }
}