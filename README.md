# Kafka IoT Battery Simulator

This demo has three small projects:

- `battery-producer`: Spring Boot Kafka producer that emits simulated battery telemetry.
- `battery-consumer`: Spring Boot Kafka consumer that publishes telemetry to Redis Pub/Sub and forwards live Redis messages to WebSocket/STOMP topics by IMEI.
- `battery-frontend`: React app that subscribes to one battery IMEI at a time.

Kafka receives telemetry for every simulated battery. Redis Pub/Sub fans live events out by battery IMEI only to consumer instances with matching active WebSocket subscriptions. Browser clients only receive the WebSocket topic they subscribe to, such as `/topic/battery/IMEI-00001`.

## Prerequisites

- Docker and Docker Compose
- Java 17+
- Maven
- Node.js 18+

## Run

Start Kafka, Redis, and Kafka UI:

```bash
docker compose up -d
```

Run the producer:

```bash
cd battery-producer
mvn spring-boot:run
```

Run the consumer in another terminal:

```bash
cd battery-consumer
mvn spring-boot:run
```

Run the frontend in another terminal:

```bash
cd battery-frontend
npm install
npm run dev
```

Open:

```text
http://localhost:5173
```

Kafka UI is available at:

```text
http://localhost:8080
```

## Try It

Use one of these IMEIs:

```text
IMEI-00001
IMEI-00002
IMEI-00003
```

The producer emits telemetry for `IMEI-00001` through `IMEI-00100` every 10 seconds.

Open two browser tabs:

- Tab 1 subscribes to `IMEI-00001`
- Tab 2 subscribes to `IMEI-00002`

Each tab receives only its chosen IMEI. If two tabs subscribe to the same IMEI, both receive the same updates.

## Configuration

Producer:

- Port: `8081`
- Kafka topic: `battery-telemetry`
- Publish rate: `app.simulator.publish-rate-ms`
- Battery count: `app.simulator.battery-count`

Consumer:

- Port: `8082`
- WebSocket endpoint: `http://localhost:8082/ws`
- STOMP destination pattern: `/topic/battery/{imei}`
- Kafka consumer group: `battery-live-consumer`
- Redis channel pattern: `battery:live:{imei}`
- Redis host override: `REDIS_HOST`
- Redis port override: `REDIS_PORT`

Frontend:

- Dev server: `http://localhost:5173`
- Optional socket URL override: `VITE_SOCKET_URL=http://localhost:8082/ws`

## Scaling Note

The consumer uses Spring's in-memory simple broker:

```java
registry.enableSimpleBroker("/topic");
```

Redis Pub/Sub bridges multiple `battery-consumer` instances:

1. Kafka delivers each event to one consumer instance in the `battery-live-consumer` group.
2. That instance publishes the event to Redis channel `battery:live:{imei}`.
3. A consumer instance subscribes to a battery's Redis channel only while it has local WebSocket clients watching that IMEI.
4. Only subscribed instances receive the Redis Pub/Sub event and forward it to their local WebSocket clients.

Redis is configured with an AOF-backed Docker volume, but Pub/Sub messages are still live-only and are not replayed to disconnected consumers.
