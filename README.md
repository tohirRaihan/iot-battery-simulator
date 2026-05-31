# Kafka IoT Battery Simulator

This demo has three small projects:

- `battery-producer`: Spring Boot Kafka producer that emits simulated battery telemetry.
- `battery-consumer`: Spring Boot Kafka consumer that forwards telemetry to WebSocket/STOMP topics by IMEI.
- `battery-frontend`: React app that subscribes to one battery IMEI at a time.

Kafka receives telemetry for every simulated battery. Browser clients only receive the WebSocket topic they subscribe to, such as `/topic/battery/IMEI-00001`.

## Prerequisites

- Docker and Docker Compose
- Java 17+
- Maven
- Node.js 18+

## Run

Start Kafka and Kafka UI:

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

Frontend:

- Dev server: `http://localhost:5173`
- Optional socket URL override: `VITE_SOCKET_URL=http://localhost:8082/ws`

## Scaling Note

The consumer uses Spring's in-memory simple broker:

```java
registry.enableSimpleBroker("/topic");
```

That is intentionally simple and works well for one `battery-consumer` instance. For multiple WebSocket server instances, use a shared broker relay such as RabbitMQ or ActiveMQ, or add a Redis Pub/Sub bridge so messages consumed by one instance can reach clients connected to another instance.
