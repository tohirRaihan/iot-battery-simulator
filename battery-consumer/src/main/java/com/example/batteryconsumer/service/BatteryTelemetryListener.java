package com.example.batteryconsumer.service;

import com.example.batteryconsumer.model.BatteryTelemetry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

@Service
public class BatteryTelemetryListener {

    private static final Logger log = LoggerFactory.getLogger(BatteryTelemetryListener.class);

    private final SimpMessagingTemplate messagingTemplate;

    public BatteryTelemetryListener(SimpMessagingTemplate messagingTemplate) {
        this.messagingTemplate = messagingTemplate;
    }

    @KafkaListener(topics = "${app.kafka.topic}", groupId = "battery-live-consumer")
    public void consume(BatteryTelemetry telemetry) {
        String destination = "/topic/battery/" + telemetry.imei();
        messagingTemplate.convertAndSend(destination, telemetry);
        log.info("Forwarded {} soc={} to {}", telemetry.imei(), telemetry.soc(), destination);
    }
}
