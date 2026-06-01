# WebSocket Scaling Problem and Redis Pub/Sub Solution

This document explains the WebSocket scaling problem in this project, the possible solutions, and why the current implementation uses Redis Pub/Sub with per-battery active subscriptions.

## Current Context

The project has three main parts:

- `battery-producer`: publishes simulated battery telemetry to Kafka.
- `battery-consumer`: consumes telemetry from Kafka and delivers live updates to browser clients through WebSocket/STOMP.
- `battery-frontend`: connects to the backend WebSocket endpoint and subscribes to one battery IMEI.

The frontend subscribes to a STOMP destination like this:

```text
/topic/battery/IMEI-00001
```

The WebSocket connection URL is:

```text
http://localhost:8082/ws
```

These two values mean different things:

- `/ws` is the WebSocket/SockJS connection endpoint.
- `/topic/battery/{imei}` is the STOMP destination the browser wants to receive messages from.

## The Single-Instance Design

With one `battery-consumer` instance, the original flow is simple:

```mermaid
flowchart LR
    Producer[battery-producer] --> Kafka[(Kafka topic<br/>battery-telemetry)]
    Kafka --> Consumer[battery-consumer]
    Consumer --> Broker[Spring in-memory<br/>STOMP broker]
    Broker --> Browser[Frontend browser<br/>/topic/battery/IMEI-00001]
```

Spring WebSocket is configured with an in-memory broker:

```java
registry.enableSimpleBroker("/topic");
```

That broker lives only inside the running JVM. If there is one `battery-consumer`, that is fine.

## The Multi-Instance Problem

In a microservice architecture, there may be multiple `battery-consumer` instances:

```text
consumer-A
consumer-B
consumer-C
```

Kafka distributes messages across instances in the same consumer group:

```yaml
spring.kafka.consumer.group-id: battery-live-consumer
```

That means a Kafka message is consumed by one instance only.

The problem appears when the browser is connected to one instance, but Kafka delivers the event to another instance.

```mermaid
flowchart LR
    Browser[Browser subscribed<br/>/topic/battery/IMEI-00001] --> ConsumerA[consumer-A<br/>has WebSocket session]
    Kafka[(Kafka)] --> ConsumerB[consumer-B<br/>consumes IMEI-00001 event]
    ConsumerB --> LocalBrokerB[consumer-B local<br/>STOMP broker]
    LocalBrokerB -. no route .-> Browser
```

In this case:

1. Browser is connected to `consumer-A`.
2. Kafka event for `IMEI-00001` is consumed by `consumer-B`.
3. `consumer-B` sends to its own local in-memory broker.
4. The browser on `consumer-A` never receives the event.

This happens because each Spring `enableSimpleBroker("/topic")` broker is local memory only. The brokers across instances do not share subscriptions or messages.

## Possible Solutions

### Option 1: Run One Consumer Instance

This is the simplest option.

```text
Kafka -> one battery-consumer -> WebSocket clients
```

It works for learning and small demos, but it does not provide horizontal scaling.

### Option 2: Sticky Sessions Only

Sticky sessions keep a browser connected to the same backend instance.

This helps WebSocket connection stability, but it does not solve the Kafka routing problem:

```text
Browser sticks to consumer-A.
Kafka may still deliver the battery event to consumer-B.
```

Sticky sessions are useful, but not sufficient by themselves.

### Option 3: RabbitMQ or ActiveMQ STOMP Broker Relay

Spring can use an external STOMP broker:

```java
registry.enableStompBrokerRelay("/topic");
```

Then all WebSocket instances share the same broker.

```mermaid
flowchart LR
    Kafka[(Kafka)] --> ConsumerB[consumer-B]
    ConsumerB --> Rabbit[(RabbitMQ / ActiveMQ<br/>STOMP broker)]
    Rabbit --> ConsumerA[consumer-A<br/>WebSocket connection]
    ConsumerA --> Browser[Browser]
```

This is strong when the app needs broker-level STOMP routing, acknowledgements, queues, retries, or more production messaging features.

For this project, it adds another broker even though Kafka and Redis already exist.

### Option 4: Every WebSocket Instance Consumes All Kafka Events

Each WebSocket instance could use a different Kafka consumer group. Then every instance receives every event.

```text
consumer-A group = ws-A
consumer-B group = ws-B
consumer-C group = ws-C
```

This works, but it is wasteful at scale. With 100,000 batteries producing every 10 seconds, the system has about:

```text
100,000 / 10 = 10,000 events per second
```

If 10 WebSocket instances each receive all events, that becomes 100,000 delivered Kafka messages per second across the WebSocket layer, even if only a few batteries are being watched.

### Option 5: Redis Pub/Sub Bridge

Redis Pub/Sub can be used as a lightweight live fan-out layer between Kafka consumers and WebSocket instances.

This project already uses Kafka and Redis, and the requirement is live data only. That makes Redis Pub/Sub a practical fit.

## Why Redis Was Chosen Here

Redis Pub/Sub is a good match because:

- The requirement is live updates only.
- Missed messages while a browser is disconnected are acceptable.
- Redis already exists in the project.
- Kafka remains the durable event stream.
- Redis only bridges live delivery between service instances.
- The frontend does not need to change.

RabbitMQ is a better fit if the project needs durable broker queues, acknowledgements, retries, dead-letter queues, or STOMP broker relay features. For this project, Redis is simpler and enough for live fan-out.

## Why Per-Battery Redis Channels Are Used

A simple Redis bridge could use one shared channel:

```text
battery-telemetry-live
```

But then every `battery-consumer` instance receives every battery event.

At 10,000 events per second, that can become expensive:

```text
5 consumer instances = 50,000 Redis Pub/Sub deliveries per second
20 consumer instances = 200,000 Redis Pub/Sub deliveries per second
```

The improved design uses one Redis channel per battery:

```text
battery:live:IMEI-00001
battery:live:IMEI-00002
battery:live:IMEI-00003
```

Each `battery-consumer` instance subscribes only to channels that have active local WebSocket clients.

## Current Redis Pub/Sub Flow

```mermaid
flowchart LR
    Producer[battery-producer] --> Kafka[(Kafka<br/>battery-telemetry)]
    Kafka --> ConsumerB[consumer-B<br/>Kafka listener]
    ConsumerB --> Redis[(Redis Pub/Sub<br/>battery:live:IMEI-00001)]
    Redis --> ConsumerA[consumer-A<br/>active Redis subscriber]
    ConsumerA --> BrokerA[consumer-A local<br/>STOMP broker]
    BrokerA --> Browser[Browser subscribed<br/>/topic/battery/IMEI-00001]
```

Detailed steps:

1. Browser connects to one `battery-consumer` instance through `/ws`.
2. Browser subscribes to `/topic/battery/IMEI-00001`.
3. That consumer instance subscribes to Redis channel `battery:live:IMEI-00001`.
4. Kafka delivers an `IMEI-00001` event to any consumer instance in the Kafka group.
5. The Kafka-consuming instance publishes the event to Redis channel `battery:live:IMEI-00001`.
6. Redis pushes the event to all instances subscribed to that channel.
7. Each subscribed instance forwards the event to its local WebSocket clients at `/topic/battery/IMEI-00001`.

## Code Reference: Kafka To Redis

Kafka messages are consumed in:

```text
battery-consumer/src/main/java/com/example/batteryconsumer/service/BatteryTelemetryListener.java
```

Important behavior:

```java
@KafkaListener(topics = "${app.kafka.topic}", groupId = "battery-live-consumer")
public void consume(BatteryTelemetry telemetry) {
    String payload = objectMapper.writeValueAsString(telemetry);
    String channel = channelForImei(telemetry.imei());
    redisTemplate.convertAndSend(channel, payload);
}
```

The Redis channel is built from the IMEI:

```java
private String channelForImei(String imei) {
    return channelPrefix + ":" + imei;
}
```

With this config:

```yaml
app:
  redis:
    channel-prefix: battery:live
```

An event for `IMEI-00001` is published to:

```text
battery:live:IMEI-00001
```

## Code Reference: WebSocket Subscribe Tracking

The frontend subscribes to:

```text
/topic/battery/{imei}
```

The backend intercepts STOMP commands in:

```text
battery-consumer/src/main/java/com/example/batteryconsumer/service/BatteryWebSocketSubscriptionInterceptor.java
```

Important behavior:

```java
if (StompCommand.SUBSCRIBE.equals(command)) {
    handleSubscribe(accessor);
} else if (StompCommand.UNSUBSCRIBE.equals(command)) {
    handleUnsubscribe(accessor);
} else if (StompCommand.DISCONNECT.equals(command)) {
    handleDisconnect(accessor);
}
```

The interceptor only tracks destinations that start with:

```java
private static final String BATTERY_DESTINATION_PREFIX = "/topic/battery/";
```

When the first local browser subscribes to an IMEI:

```java
if (newCount == 1) {
    subscriptionManager.subscribe(imei);
}
```

When the last local browser leaves:

```java
subscriptionManager.unsubscribe(imei);
```

This keeps Redis subscriptions active only while needed.

## Code Reference: Dynamic Redis Subscribe And Unsubscribe

Redis channel subscriptions are managed in:

```text
battery-consumer/src/main/java/com/example/batteryconsumer/service/RedisBatterySubscriptionManager.java
```

Subscribe:

```java
listenerContainer.addMessageListener(
    subscriberProvider.getObject(),
    new ChannelTopic(channel)
);
```

Unsubscribe:

```java
listenerContainer.removeMessageListener(
    subscriberProvider.getObject(),
    new ChannelTopic(channel)
);
```

The `ObjectProvider` is used to avoid a Spring bean dependency cycle with `SimpMessagingTemplate`.

## Code Reference: Redis To WebSocket

Redis messages are handled in:

```text
battery-consumer/src/main/java/com/example/batteryconsumer/service/RedisBatteryTelemetrySubscriber.java
```

Important behavior:

```java
BatteryTelemetry telemetry = objectMapper.readValue(payload, BatteryTelemetry.class);
String destination = "/topic/battery/" + telemetry.imei();
messagingTemplate.convertAndSend(destination, telemetry);
```

This forwards the Redis event to the local Spring WebSocket broker. Only browser sessions connected to this instance and subscribed to that STOMP destination receive the message.

## Full Multi-Instance Example

Assume:

```text
consumer-A has a browser watching IMEI-00001
consumer-B consumes the Kafka event for IMEI-00001
```

Flow:

```mermaid
sequenceDiagram
    participant Browser as Browser
    participant A as consumer-A
    participant Redis as Redis
    participant Kafka as Kafka
    participant B as consumer-B

    Browser->>A: CONNECT /ws
    Browser->>A: SUBSCRIBE /topic/battery/IMEI-00001
    A->>Redis: SUBSCRIBE battery:live:IMEI-00001

    Kafka->>B: telemetry event for IMEI-00001
    B->>Redis: PUBLISH battery:live:IMEI-00001
    Redis->>A: message for IMEI-00001
    A->>Browser: MESSAGE /topic/battery/IMEI-00001
```

This works even though `consumer-B` consumed the Kafka event and `consumer-A` owns the WebSocket connection.

## What Redis Does Not Do Here

Redis Pub/Sub does not store messages as keys.

That means:

- Messages do not appear in DataGrip as Redis keys.
- Messages are not replayed to disconnected clients.
- A Redis volume does not make Pub/Sub messages recoverable.
- If no instance is subscribed to `battery:live:IMEI-00001`, that published message is dropped by Pub/Sub.

This is acceptable for the current requirement: live data only.

## Production Notes

For production, keep these points in mind:

- All `battery-consumer` instances must use the same Kafka consumer group.
- All instances must connect to the same Redis Pub/Sub deployment.
- A load balancer must support WebSocket upgrades.
- Sticky sessions are not required for correctness in this Redis design, but they can still help connection stability.
- Redis Pub/Sub is live-only. Use Redis keys, Redis Streams, a database, or Kafka replay if reconnect history is required later.
- If regular cache workload becomes heavy, consider a separate Redis deployment for live Pub/Sub so live telemetry traffic does not affect cache latency.

## Summary

The original problem is that Spring's simple WebSocket broker is local to one `battery-consumer` instance. With multiple instances, Kafka may deliver an event to an instance that does not own the browser connection.

Redis solves this by becoming a shared live fan-out layer:

```text
Kafka consumer instance -> Redis per-battery channel -> WebSocket-owning instances
```

The per-battery active subscription design keeps the system efficient because each instance only receives Redis messages for batteries that its local browser clients are actually watching.
