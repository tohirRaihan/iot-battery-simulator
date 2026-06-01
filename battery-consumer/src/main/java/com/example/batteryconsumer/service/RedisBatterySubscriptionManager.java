package com.example.batteryconsumer.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Service;

@Service
public class RedisBatterySubscriptionManager {

    private static final Logger log = LoggerFactory.getLogger(RedisBatterySubscriptionManager.class);

    private final RedisMessageListenerContainer listenerContainer;
    private final ObjectProvider<RedisBatteryTelemetrySubscriber> subscriberProvider;
    private final String channelPrefix;

    public RedisBatterySubscriptionManager(
        RedisMessageListenerContainer listenerContainer,
        ObjectProvider<RedisBatteryTelemetrySubscriber> subscriberProvider,
        @Value("${app.redis.channel-prefix}") String channelPrefix
    ) {
        this.listenerContainer = listenerContainer;
        this.subscriberProvider = subscriberProvider;
        this.channelPrefix = channelPrefix;
    }

    public synchronized void subscribe(String imei) {
        String channel = channelForImei(imei);
        listenerContainer.addMessageListener(subscriberProvider.getObject(), new ChannelTopic(channel));
        log.info("Subscribed to Redis channel {}", channel);
    }

    public synchronized void unsubscribe(String imei) {
        String channel = channelForImei(imei);
        listenerContainer.removeMessageListener(subscriberProvider.getObject(), new ChannelTopic(channel));
        log.info("Unsubscribed from Redis channel {}", channel);
    }

    private String channelForImei(String imei) {
        return channelPrefix + ":" + imei;
    }
}
