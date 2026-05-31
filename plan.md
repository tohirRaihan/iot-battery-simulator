# Kafka IoT Battery Simulator Plan

## Goal

Build three simple projects that demonstrate user-specific live battery data delivery:

1. `battery-producer`: Spring Boot Kafka producer that emits simulated battery telemetry every 10 seconds.
2. `battery-consumer`: Separate Spring Boot Kafka consumer that receives telemetry and forwards only requested battery IMEI data to connected socket clients.
3. `battery-frontend`: React app where a user enters a battery IMEI, starts receiving live updates for that IMEI, and can stop the live stream.

The main learning goal is to understand how Kafka can carry all battery events while WebSocket/STOMP subscriptions can deliver only battery-specific data to each user.

## High-Level Architecture

```text
+-------------------+        Kafka topic         +-------------------+
| battery-producer  |  ------------------------> | battery-consumer  |
| Spring Boot       |    battery-telemetry       | Spring Boot       |
+-------------------+                           +---------+---------+
                                                          |
                                                          | WebSocket/STOMP
                                                          |
                                                  +-------v--------+
                                                  | React frontend |
                                                  +----------------+
```

Data flow:

1. Producer generates random battery telemetry for a fixed list of IMEI numbers.
2. Producer publishes every telemetry event to a Kafka topic named `battery-telemetry`.
3. Consumer listens to `battery-telemetry`.
4. Consumer forwards each event to a WebSocket destination based on IMEI:

```text
/topic/battery/{imei}
```

5. Frontend subscribes only to the destination for the requested IMEI.
6. Multiple frontend users can subscribe to different IMEIs at the same time.

## Repository Structure

Create this structure:

```text
ai-plan/
  docker-compose.yml
  battery-producer/
  battery-consumer/
  battery-frontend/
  README.md
```

Use separate Spring Boot projects for producer and consumer.

## Technology Choices

Backend:

- Java 21 or Java 17
- Spring Boot
- Spring Kafka
- Spring WebSocket
- Maven
- Kafka running through Docker Compose

Frontend:

- React
- Vite
- TypeScript is optional, but plain JavaScript is simpler for learning
- `@stomp/stompjs`
- `sockjs-client`

Kafka:

- Single Kafka broker for local development
- One topic: `battery-telemetry`
- JSON message payloads

## Docker Compose

Create `docker-compose.yml` in the repo root.

Use Kafka in KRaft mode if possible to avoid ZooKeeper. Keep the setup minimal.

Services:

- `kafka`
- optional `kafka-ui` for observing messages

Kafka ports:

- internal broker port: `9092`
- host port: `9092`

Suggested topic:

```text
battery-telemetry
```

Kafka topic creation can be handled either by:

- Spring Kafka auto topic creation in the producer, or
- a Kafka init container.

For simplicity, define a `NewTopic` bean in the producer project.

## Shared Message Contract

Both backend projects should use the same telemetry JSON shape.

Create a simple DTO in both projects:

```java
public record BatteryTelemetry(
    String imei,
    int soc,
    String chargingState,
    double voltage,
    double current,
    double temperature,
    int cycleCount,
    long timestamp
) {}
```

Field meanings:

- `imei`: battery identifier.
- `soc`: state of charge, from `0` to `100`.
- `chargingState`: either `CHARGING` or `DISCHARGING`.
- `voltage`: random realistic voltage value.
- `current`: positive while charging, negative while discharging.
- `temperature`: random battery temperature.
- `cycleCount`: random or slowly changing cycle count.
- `timestamp`: event creation time in epoch milliseconds.

Keep DTOs duplicated in both services for simplicity. Later, this could be moved to a shared library, but that adds unnecessary complexity for the learning goal.

## Producer Project Plan

Project name:

```text
battery-producer
```

Main responsibilities:

- Hold a constant array/list of IMEI values.
- Maintain last known state for every IMEI.
- Generate new telemetry every 10 seconds.
- Publish generated telemetry to Kafka.

### Producer Dependencies

Use Spring Initializr or create manually with:

- Spring Web, optional but useful for health checks
- Spring Kafka
- Spring Boot Actuator, optional

Maven dependencies:

```xml
spring-boot-starter-web
spring-kafka
spring-boot-starter-actuator
```

### Producer Configuration

`application.yml`:

```yaml
server:
  port: 8081

spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer

app:
  kafka:
    topic: battery-telemetry
```

### IMEI Constants

Create a constant list:

```java
private static final List<String> IMEIS = List.of(
    "IMEI-00001",
    "IMEI-00002",
    "IMEI-00003",
    "IMEI-00004",
    "IMEI-00005"
);
```

For the final demonstration, increase this to 100 IMEIs:

```text
IMEI-00001 through IMEI-00100
```

Start with 5 while testing so logs stay readable.

### State Handling

Create an internal mutable class:

```java
class BatteryState {
    int soc;
    String chargingState;
    int cycleCount;
}
```

Keep a map:

```java
Map<String, BatteryState> statesByImei = new ConcurrentHashMap<>();
```

Initialize each IMEI with:

- random `soc`, for example `20` to `90`
- random charging state
- random cycle count

### SOC Rules

Every 10 seconds, generate one new event for each IMEI.

Rules:

- If `chargingState == CHARGING`, `soc` can increase by `0`, `1`, or `2`.
- If `chargingState == DISCHARGING`, `soc` can decrease by `0`, `1`, or `2`.
- `soc` must always stay between `0` and `100`.
- If `soc >= 100`, force state to `DISCHARGING`.
- If `soc <= 5`, force state to `CHARGING`.
- Occasionally flip state randomly, for example 5 percent chance per event.

This gives realistic continuous behavior for the same IMEI.

### Random Battery Data

Generate values with simple ranges:

Charging:

- voltage: `52.0` to `58.4`
- current: `5.0` to `20.0`

Discharging:

- voltage: `44.0` to `54.0`
- current: `-1.0` to `-30.0`

Other fields:

- temperature: `20.0` to `45.0`
- cycle count: keep stable or increase rarely
- timestamp: `System.currentTimeMillis()`

### Scheduling

Enable scheduling:

```java
@EnableScheduling
```

Use:

```java
@Scheduled(fixedRate = 10_000)
public void publishTelemetry() {
    // generate and send one event per IMEI
}
```

### Kafka Publishing

Use Kafka key as IMEI:

```java
kafkaTemplate.send(topic, telemetry.imei(), telemetry);
```

Reason:

- Same IMEI will go to the same Kafka partition when multiple partitions exist.
- Ordering for one battery is preserved within a partition.
- This is important for scaling consumers later.

### Topic Configuration

Create a topic bean:

```java
@Bean
NewTopic batteryTelemetryTopic() {
    return TopicBuilder.name("battery-telemetry")
        .partitions(6)
        .replicas(1)
        .build();
}
```

Use 6 partitions locally to demonstrate scaling.

## Consumer Project Plan

Project name:

```text
battery-consumer
```

Main responsibilities:

- Consume Kafka messages from `battery-telemetry`.
- Receive all battery telemetry events.
- Publish each event to the WebSocket/STOMP destination for that event's IMEI.
- Let frontend clients subscribe to `/topic/battery/{imei}`.

### Consumer Dependencies

Maven dependencies:

```xml
spring-boot-starter-web
spring-kafka
spring-boot-starter-websocket
spring-boot-starter-actuator
```

### Consumer Configuration

`application.yml`:

```yaml
server:
  port: 8082

spring:
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: battery-live-consumer
      auto-offset-reset: latest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "*"

app:
  kafka:
    topic: battery-telemetry
```

Use `auto-offset-reset: latest` because the UI cares about live data, not old history.

### WebSocket Configuration

Create WebSocket config:

```java
@Configuration
@EnableWebSocketMessageBroker
public class WebSocketConfig implements WebSocketMessageBrokerConfigurer {

    @Override
    public void configureMessageBroker(MessageBrokerRegistry registry) {
        registry.enableSimpleBroker("/topic");
        registry.setApplicationDestinationPrefixes("/app");
    }

    @Override
    public void registerStompEndpoints(StompEndpointRegistry registry) {
        registry.addEndpoint("/ws")
            .setAllowedOriginPatterns("*")
            .withSockJS();
    }
}
```

Frontend connection URL:

```text
http://localhost:8082/ws
```

Frontend subscription destination:

```text
/topic/battery/{imei}
```

### Kafka Listener

Consumer listener:

```java
@KafkaListener(topics = "${app.kafka.topic}", groupId = "battery-live-consumer")
public void consume(BatteryTelemetry telemetry) {
    messagingTemplate.convertAndSend(
        "/topic/battery/" + telemetry.imei(),
        telemetry
    );
}
```

Inject:

```java
private final SimpMessagingTemplate messagingTemplate;
```

### Why This Delivers User-Specific Data

Every connected frontend chooses the exact topic destination it wants:

```text
/topic/battery/IMEI-00001
```

If Kafka emits events for 100 batteries, the consumer receives all events, but WebSocket clients only receive messages sent to the destination they subscribed to.

Examples:

- User A subscribes to `/topic/battery/IMEI-00001`
- User B subscribes to `/topic/battery/IMEI-00002`
- User C subscribes to `/topic/battery/IMEI-00001`

When telemetry for `IMEI-00001` arrives:

- User A receives it.
- User C receives it.
- User B does not receive it.

## Frontend Project Plan

Project name:

```text
battery-frontend
```

Main responsibilities:

- Show an input for battery IMEI.
- Start WebSocket connection and subscribe to that IMEI.
- Display live battery telemetry.
- Stop subscription and disconnect/cleanup when requested.

### Frontend Setup

Create with Vite:

```bash
npm create vite@latest battery-frontend -- --template react
```

Install:

```bash
npm install @stomp/stompjs sockjs-client
```

### Frontend UI

Keep one page with:

- IMEI input
- Start button
- Stop button
- Connection status
- Latest telemetry panel
- Optional event log showing last 10 events

Example IMEI placeholders:

```text
IMEI-00001
IMEI-00002
IMEI-00003
```

### Frontend Socket Logic

Use STOMP client:

```javascript
import { Client } from '@stomp/stompjs';
import SockJS from 'sockjs-client';
```

Start flow:

1. Read IMEI input.
2. Create STOMP client.
3. Connect to `http://localhost:8082/ws`.
4. On connect, subscribe to `/topic/battery/${imei}`.
5. Parse incoming JSON and store latest telemetry in state.

Stop flow:

1. Unsubscribe from current subscription.
2. Deactivate STOMP client.
3. Clear connection status or mark as stopped.

Important frontend state:

```javascript
const [imei, setImei] = useState('');
const [connected, setConnected] = useState(false);
const [latest, setLatest] = useState(null);
const [events, setEvents] = useState([]);
const clientRef = useRef(null);
const subscriptionRef = useRef(null);
```

### Frontend Subscription Example

```javascript
const destination = `/topic/battery/${imei}`;

subscriptionRef.current = client.subscribe(destination, (message) => {
  const telemetry = JSON.parse(message.body);
  setLatest(telemetry);
  setEvents((prev) => [telemetry, ...prev].slice(0, 10));
});
```

### Frontend Cleanup

When component unmounts:

```javascript
useEffect(() => {
  return () => {
    subscriptionRef.current?.unsubscribe();
    clientRef.current?.deactivate();
  };
}, []);
```

## Scaling Plan

This design should work with multiple instances if configured correctly.

### Producer Scaling

For this learning project, run one producer instance.

If multiple producer instances run with the same IMEI list, duplicate telemetry will be produced. To scale producers safely later:

- split IMEIs across producer instances, or
- assign producer ownership by config, or
- use a database/table that marks which producer owns which IMEI range.

Keep producer single-instance for now.

### Kafka Scaling

Use Kafka partitions.

Recommended local topic:

```text
6 partitions
```

Why:

- Kafka can distribute IMEI keys across partitions.
- Events for the same IMEI stay ordered because the IMEI is the message key.
- Multiple consumer instances in the same consumer group can share partitions.

### Consumer Scaling

The Kafka consumer side scales by running multiple `battery-consumer` instances with the same consumer group:

```text
battery-live-consumer
```

Kafka assigns partitions to instances.

Example:

- Topic has 6 partitions.
- Run 3 consumer instances.
- Each instance gets about 2 partitions.

Important detail:

- A WebSocket connection lives on one consumer server instance.
- A Kafka event may be consumed by a different consumer instance.
- If using only Spring's in-memory simple broker, cross-instance WebSocket delivery is limited.

### Important Scaling Issue With WebSocket

The simple WebSocket broker:

```java
registry.enableSimpleBroker("/topic");
```

works for one consumer instance.

With multiple consumer instances:

- User A may be connected to consumer instance 1.
- Kafka event for User A's battery may be consumed by consumer instance 2.
- Instance 2 sends to its own local WebSocket broker.
- User A connected to instance 1 will not receive that message.

So the basic simple broker is good for learning, but not enough for real horizontal scaling.

### Scalable WebSocket Options

There are three practical options.

Option 1: Sticky sessions at the load balancer

- Keeps a user's WebSocket connected to the same instance.
- Does not fully solve the Kafka partition delivery issue by itself.
- Useful but not sufficient alone.

Option 2: External STOMP broker relay

- Use RabbitMQ or ActiveMQ as the WebSocket message broker.
- Configure Spring:

```java
registry.enableStompBrokerRelay("/topic")
    .setRelayHost("localhost")
    .setRelayPort(61613);
```

- All consumer instances publish WebSocket messages to the shared broker.
- Any frontend connected through any instance can receive the message.
- This is the recommended production-style scaling path.

Option 3: Redis Pub/Sub bridge

- Kafka consumer publishes battery messages to Redis channels.
- All WebSocket instances subscribe to Redis and forward messages to local clients.
- Works, but adds custom bridge code.

Recommended implementation path:

1. First build with `enableSimpleBroker` for clarity.
2. Document that it is single-consumer-instance WebSocket delivery.
3. Add optional RabbitMQ STOMP broker relay afterward to make multiple consumer instances work correctly.

## Suggested Implementation Order

1. Create `docker-compose.yml` with Kafka.
2. Start Kafka and verify it is reachable on `localhost:9092`.
3. Create `battery-producer` Spring Boot project.
4. Add `BatteryTelemetry` DTO.
5. Add Kafka producer config.
6. Add topic creation bean.
7. Add battery simulation service.
8. Add scheduled publishing every 10 seconds.
9. Run producer and check logs.
10. Create `battery-consumer` Spring Boot project.
11. Add `BatteryTelemetry` DTO.
12. Add Kafka consumer config.
13. Add WebSocket/STOMP config.
14. Add Kafka listener that forwards to `/topic/battery/{imei}`.
15. Run consumer and verify it receives Kafka messages.
16. Create `battery-frontend` React project.
17. Add IMEI input and Start/Stop buttons.
18. Add STOMP/SockJS connection code.
19. Subscribe to `/topic/battery/{imei}`.
20. Display latest telemetry and last 10 events.
21. Test with two browser tabs and two different IMEIs.
22. Test with two browser tabs using the same IMEI.
23. Add README run instructions.
24. Optionally add RabbitMQ broker relay for true multi-instance WebSocket scaling.

## Testing Plan

### Local Smoke Test

Run services:

```bash
docker compose up -d
cd battery-producer && ./mvnw spring-boot:run
cd battery-consumer && ./mvnw spring-boot:run
cd battery-frontend && npm run dev
```

Open frontend:

```text
http://localhost:5173
```

Test IMEI:

```text
IMEI-00001
```

Expected result:

- New telemetry appears roughly every 10 seconds.
- SOC changes consistently for the same IMEI.
- Charging state affects SOC direction.

### User-Specific Delivery Test

Open two browser tabs.

Tab 1:

```text
IMEI-00001
```

Tab 2:

```text
IMEI-00002
```

Expected result:

- Tab 1 only receives `IMEI-00001`.
- Tab 2 only receives `IMEI-00002`.

Open a third tab:

```text
IMEI-00001
```

Expected result:

- Tab 1 and Tab 3 receive the same `IMEI-00001` updates.
- Tab 2 still receives only `IMEI-00002`.

### Stop Button Test

1. Start streaming `IMEI-00001`.
2. Confirm updates arrive.
3. Click Stop.
4. Wait more than 10 seconds.

Expected result:

- No new events appear after stopping.
- Connection status changes to stopped or disconnected.

### Kafka Verification

Use Kafka UI or console consumer to check raw events:

```bash
docker exec -it <kafka-container> kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic battery-telemetry \
  --from-beginning
```

Expected result:

- Events for all IMEIs appear in Kafka.
- Frontend only receives the subscribed IMEI.

## Minimal Class List

Producer:

```text
BatteryProducerApplication.java
config/KafkaTopicConfig.java
model/BatteryTelemetry.java
service/BatterySimulationService.java
service/BatteryTelemetryPublisher.java
```

Consumer:

```text
BatteryConsumerApplication.java
config/WebSocketConfig.java
model/BatteryTelemetry.java
service/BatteryTelemetryListener.java
```

Frontend:

```text
src/App.jsx
src/main.jsx
src/App.css
```

## Important Simplicity Rules

Keep the first implementation simple:

- No database.
- No authentication.
- No user account model.
- No historical telemetry query.
- No complex DTO mapping layer.
- No custom binary protocol.
- No manual thread management.
- No microservice discovery.

Focus only on:

- Kafka producer
- Kafka consumer
- WebSocket/STOMP delivery
- React subscribe/unsubscribe behavior

## Future Improvements

After the simple version works, consider:

- Add RabbitMQ STOMP broker relay for real multi-instance WebSocket scaling.
- Add authentication so users can only subscribe to their own IMEI.
- Add a database for latest battery state.
- Add REST endpoint to fetch current snapshot before live updates start.
- Add Kafka Schema Registry or shared DTO library.
- Add Dockerfiles for producer and consumer.
- Add health checks.
- Add frontend environment variable for WebSocket URL.

## Final Expected Demo

The final demo should show:

1. Kafka receives simulated telemetry for many batteries.
2. React user enters `IMEI-00001`.
3. React subscribes to `/topic/battery/IMEI-00001`.
4. User sees only `IMEI-00001` updates.
5. Another browser tab enters `IMEI-00002`.
6. That tab sees only `IMEI-00002` updates.
7. Stop button unsubscribes and updates stop.

This proves the core idea: Kafka carries all events, while WebSocket topic subscriptions filter the live stream by battery IMEI for each connected user.
