package com.example.batteryproducer.service;

import com.example.batteryproducer.model.BatteryTelemetry;
import jakarta.annotation.PostConstruct;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.IntStream;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class BatterySimulationService {

    private static final String CHARGING = "CHARGING";
    private static final String DISCHARGING = "DISCHARGING";

    private final Map<String, BatteryState> statesByImei = new ConcurrentHashMap<>();
    private final int batteryCount;

    public BatterySimulationService(@Value("${app.simulator.battery-count:100}") int batteryCount) {
        this.batteryCount = batteryCount;
    }

    @PostConstruct
    void initializeStates() {
        imeis().forEach(imei -> statesByImei.put(imei, BatteryState.random()));
    }

    public List<BatteryTelemetry> generateTelemetryBatch() {
        return imeis().stream()
            .map(this::generateTelemetry)
            .toList();
    }

    private List<String> imeis() {
        return IntStream.rangeClosed(1, batteryCount)
            .mapToObj(index -> "IMEI-%05d".formatted(index))
            .toList();
    }

    private BatteryTelemetry generateTelemetry(String imei) {
        BatteryState state = statesByImei.computeIfAbsent(imei, ignored -> BatteryState.random());
        synchronized (state) {
            updateState(state);
            boolean charging = CHARGING.equals(state.chargingState);
            double voltage = charging ? randomDouble(52.0, 58.4) : randomDouble(44.0, 54.0);
            double current = charging ? randomDouble(5.0, 20.0) : -randomDouble(1.0, 30.0);

            return new BatteryTelemetry(
                imei,
                state.soc,
                state.chargingState,
                round(voltage),
                round(current),
                round(randomDouble(20.0, 45.0)),
                state.cycleCount,
                System.currentTimeMillis()
            );
        }
    }

    private void updateState(BatteryState state) {
        ThreadLocalRandom random = ThreadLocalRandom.current();

        if (random.nextDouble() < 0.05) {
            state.chargingState = CHARGING.equals(state.chargingState) ? DISCHARGING : CHARGING;
        }

        int delta = random.nextInt(0, 3);
        if (CHARGING.equals(state.chargingState)) {
            state.soc = Math.min(100, state.soc + delta);
        } else {
            state.soc = Math.max(0, state.soc - delta);
        }

        if (state.soc >= 100) {
            state.chargingState = DISCHARGING;
            state.cycleCount++;
        } else if (state.soc <= 5) {
            state.chargingState = CHARGING;
        }

        if (random.nextDouble() < 0.01) {
            state.cycleCount++;
        }
    }

    private static double randomDouble(double min, double max) {
        return ThreadLocalRandom.current().nextDouble(min, max);
    }

    private static double round(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    private static class BatteryState {
        private int soc;
        private String chargingState;
        private int cycleCount;

        private BatteryState(int soc, String chargingState, int cycleCount) {
            this.soc = soc;
            this.chargingState = chargingState;
            this.cycleCount = cycleCount;
        }

        private static BatteryState random() {
            ThreadLocalRandom random = ThreadLocalRandom.current();
            String chargingState = random.nextBoolean() ? CHARGING : DISCHARGING;
            return new BatteryState(random.nextInt(20, 91), chargingState, random.nextInt(50, 501));
        }
    }
}
