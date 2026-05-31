package com.example.batteryproducer.service;

import com.example.batteryproducer.model.BatteryTelemetry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class BatteryTelemetryPublisher {

    private static final Logger log = LoggerFactory.getLogger(BatteryTelemetryPublisher.class);

    private final KafkaTemplate<String, BatteryTelemetry> kafkaTemplate;
    private final BatterySimulationService simulationService;
    private final String topic;

    public BatteryTelemetryPublisher(
        KafkaTemplate<String, BatteryTelemetry> kafkaTemplate,
        BatterySimulationService simulationService,
        @Value("${app.kafka.topic}") String topic
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.simulationService = simulationService;
        this.topic = topic;
    }

    @Scheduled(fixedRateString = "${app.simulator.publish-rate-ms:10000}")
    public void publishTelemetry() {
        simulationService.generateTelemetryBatch().forEach(this::publish);
    }

    private void publish(BatteryTelemetry telemetry) {
        kafkaTemplate.send(topic, telemetry.imei(), telemetry)
            .whenComplete((result, ex) -> {
                if (ex != null) {
                    log.warn("Failed to publish telemetry for {}", telemetry.imei(), ex);
                    return;
                }
                log.info(
                    "Published {} soc={} state={} partition={}",
                    telemetry.imei(),
                    telemetry.soc(),
                    telemetry.chargingState(),
                    result.getRecordMetadata().partition()
                );
            });
    }
}
