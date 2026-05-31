package com.example.batteryconsumer.service;

import com.example.batteryconsumer.model.BatteryTelemetry;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

@Service
public class RedisBatteryTelemetrySubscriber implements MessageListener {

    private static final Logger log = LoggerFactory.getLogger(RedisBatteryTelemetrySubscriber.class);

    private final ObjectMapper objectMapper;
    private final SimpMessagingTemplate messagingTemplate;

    public RedisBatteryTelemetrySubscriber(ObjectMapper objectMapper, SimpMessagingTemplate messagingTemplate) {
        this.objectMapper = objectMapper;
        this.messagingTemplate = messagingTemplate;
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        String payload = new String(message.getBody(), StandardCharsets.UTF_8);
        try {
            BatteryTelemetry telemetry = objectMapper.readValue(payload, BatteryTelemetry.class);
            String destination = "/topic/battery/" + telemetry.imei();
            messagingTemplate.convertAndSend(destination, telemetry);
            log.info("Forwarded {} soc={} to {}", telemetry.imei(), telemetry.soc(), destination);
        } catch (JsonProcessingException ex) {
            log.warn("Failed to deserialize Redis telemetry payload: {}", payload, ex);
        }
    }
}
