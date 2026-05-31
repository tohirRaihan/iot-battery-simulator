package com.example.batteryproducer.model;

public record BatteryTelemetry(
    String imei,
    int soc,
    String chargingState,
    double voltage,
    double current,
    double temperature,
    int cycleCount,
    long timestamp
) {
}
