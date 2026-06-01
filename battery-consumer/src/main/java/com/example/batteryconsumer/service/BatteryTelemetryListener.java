package com.example.batteryconsumer.service;

import com.example.batteryconsumer.model.BatteryTelemetry;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class BatteryTelemetryListener {

    private static final Logger log = LoggerFactory.getLogger(BatteryTelemetryListener.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final String channelPrefix;

    public BatteryTelemetryListener(
        StringRedisTemplate redisTemplate,
        ObjectMapper objectMapper,
        @Value("${app.redis.channel-prefix}") String channelPrefix
    ) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.channelPrefix = channelPrefix;
    }

    @KafkaListener(topics = "${app.kafka.topic}", groupId = "battery-live-consumer")
    public void consume(BatteryTelemetry telemetry) {
        try {
            String payload = objectMapper.writeValueAsString(telemetry);
            String channel = channelForImei(telemetry.imei());
            redisTemplate.convertAndSend(channel, payload);
            log.info("Published {} soc={} to Redis channel {}", telemetry.imei(), telemetry.soc(), channel);
        } catch (JsonProcessingException ex) {
            log.warn("Failed to serialize telemetry for {}", telemetry.imei(), ex);
        } catch (RuntimeException ex) {
            log.warn("Failed to publish telemetry for {} to Redis", telemetry.imei(), ex);
        }
    }

    private String channelForImei(String imei) {
        return channelPrefix + ":" + imei;
    }
}
