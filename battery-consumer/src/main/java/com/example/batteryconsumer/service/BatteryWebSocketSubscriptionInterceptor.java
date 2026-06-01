package com.example.batteryconsumer.service;

import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.simp.stomp.StompCommand;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.messaging.support.ChannelInterceptor;
import org.springframework.stereotype.Component;

@Component
public class BatteryWebSocketSubscriptionInterceptor implements ChannelInterceptor {

    private static final Logger log = LoggerFactory.getLogger(BatteryWebSocketSubscriptionInterceptor.class);
    private static final String BATTERY_DESTINATION_PREFIX = "/topic/battery/";

    private final RedisBatterySubscriptionManager subscriptionManager;
    private final Map<String, Map<String, String>> imeisBySubscriptionBySession = new HashMap<>();
    private final Map<String, Integer> localSubscriberCountsByImei = new HashMap<>();

    public BatteryWebSocketSubscriptionInterceptor(RedisBatterySubscriptionManager subscriptionManager) {
        this.subscriptionManager = subscriptionManager;
    }

    @Override
    public Message<?> preSend(Message<?> message, MessageChannel channel) {
        StompHeaderAccessor accessor = StompHeaderAccessor.wrap(message);
        StompCommand command = accessor.getCommand();

        if (StompCommand.SUBSCRIBE.equals(command)) {
            handleSubscribe(accessor);
        } else if (StompCommand.UNSUBSCRIBE.equals(command)) {
            handleUnsubscribe(accessor);
        } else if (StompCommand.DISCONNECT.equals(command)) {
            handleDisconnect(accessor);
        }

        return message;
    }

    private synchronized void handleSubscribe(StompHeaderAccessor accessor) {
        String imei = imeiFromDestination(accessor.getDestination());
        String sessionId = accessor.getSessionId();
        String subscriptionId = accessor.getSubscriptionId();

        if (imei == null || sessionId == null || subscriptionId == null) {
            return;
        }

        Map<String, String> subscriptions = imeisBySubscriptionBySession.computeIfAbsent(
            sessionId,
            ignored -> new HashMap<>()
        );
        String previousImei = subscriptions.put(subscriptionId, imei);
        if (previousImei != null) {
            if (previousImei.equals(imei)) {
                return;
            }
            decrement(previousImei);
        }

        int newCount = localSubscriberCountsByImei.merge(imei, 1, Integer::sum);
        if (newCount == 1) {
            subscriptionManager.subscribe(imei);
        }
        log.info("Session {} subscribed to {} with local count {}", sessionId, imei, newCount);
    }

    private synchronized void handleUnsubscribe(StompHeaderAccessor accessor) {
        String sessionId = accessor.getSessionId();
        String subscriptionId = accessor.getSubscriptionId();

        if (sessionId == null || subscriptionId == null) {
            return;
        }

        Map<String, String> subscriptions = imeisBySubscriptionBySession.get(sessionId);
        if (subscriptions == null) {
            return;
        }

        String imei = subscriptions.remove(subscriptionId);
        if (subscriptions.isEmpty()) {
            imeisBySubscriptionBySession.remove(sessionId);
        }
        if (imei != null) {
            decrement(imei);
        }
    }

    private synchronized void handleDisconnect(StompHeaderAccessor accessor) {
        String sessionId = accessor.getSessionId();
        if (sessionId == null) {
            return;
        }

        Map<String, String> subscriptions = imeisBySubscriptionBySession.remove(sessionId);
        if (subscriptions == null) {
            return;
        }

        subscriptions.values().forEach(this::decrement);
    }

    private void decrement(String imei) {
        Integer currentCount = localSubscriberCountsByImei.get(imei);
        if (currentCount == null) {
            return;
        }

        if (currentCount <= 1) {
            localSubscriberCountsByImei.remove(imei);
            subscriptionManager.unsubscribe(imei);
            return;
        }

        int newCount = currentCount - 1;
        localSubscriberCountsByImei.put(imei, newCount);
        log.info("Reduced local subscriber count for {} to {}", imei, newCount);
    }

    private String imeiFromDestination(String destination) {
        if (destination == null || !destination.startsWith(BATTERY_DESTINATION_PREFIX)) {
            return null;
        }

        String imei = destination.substring(BATTERY_DESTINATION_PREFIX.length()).trim();
        return imei.isBlank() ? null : imei;
    }
}
