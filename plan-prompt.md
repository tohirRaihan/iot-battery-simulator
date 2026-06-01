# Planning Prompt: Kafka + WebSocket Live Battery Data With Redis Pub/Sub

Use this prompt when asking an AI assistant or engineer to create an implementation plan for scalable live battery telemetry delivery.

```text
Create a detailed implementation plan for a scalable live IoT battery telemetry system.

Context:
- There is a Kafka topic that receives telemetry for many batteries.
- Each telemetry event includes a battery IMEI.
- A frontend user enters one IMEI and wants to see live updates only for that battery.
- The frontend connects to the backend through WebSocket/STOMP.
- The frontend subscribes to a destination like:
  /topic/battery/{imei}
- The backend may run multiple instances in a microservice architecture.
- The solution only needs to show live data. Replay/history is not required.

Important scaling problem to address:
- Spring's in-memory STOMP broker with enableSimpleBroker("/topic") is local to one JVM.
- A browser may be connected to consumer instance A.
- Kafka may deliver that battery event to consumer instance B.
- If instance B sends directly to its local WebSocket broker, the browser connected to instance A will not receive the event.

Required solution mechanism:
- Use Redis Pub/Sub as a live fan-out bridge between Kafka-consuming backend instances and WebSocket-owning backend instances.
- Do not use one global Redis Pub/Sub channel for all battery telemetry.
- Use one Redis Pub/Sub channel per battery:
  battery:live:{imei}
- The Kafka consumer should publish each telemetry event to the Redis channel for that event's IMEI:
  battery:live:IMEI-00001
- Each backend instance should subscribe to a Redis battery channel only when it has at least one local WebSocket client subscribed to the matching STOMP destination:
  /topic/battery/IMEI-00001
- Each backend instance should unsubscribe from the Redis battery channel when its last local WebSocket client for that IMEI unsubscribes or disconnects.
- The backend should track local WebSocket subscriptions using STOMP SUBSCRIBE, UNSUBSCRIBE, and DISCONNECT events.
- When a Redis Pub/Sub message is received, the backend should forward it to the local STOMP destination:
  /topic/battery/{imei}
- The frontend should not need to change beyond connecting to the WebSocket endpoint and subscribing to /topic/battery/{imei}.

Expected architecture:
1. Producer publishes all battery telemetry to Kafka.
2. Kafka distributes events across backend instances in the same consumer group.
3. The backend instance that receives a Kafka event publishes it to Redis channel battery:live:{imei}.
4. Redis pushes that message only to backend instances currently subscribed to that battery channel.
5. Those backend instances forward the message to their local WebSocket clients subscribed to /topic/battery/{imei}.

The plan must explain:
- Why direct Kafka-to-local-WebSocket forwarding breaks with multiple backend instances.
- Why sticky sessions alone do not solve the issue.
- Why Redis Pub/Sub is acceptable for live-only data.
- Why per-battery Redis channels are better than one shared Redis channel.
- How Redis Pub/Sub differs from Redis cache keys and why Pub/Sub messages do not show as keys in Redis UI tools.
- The limitations: no replay, no persistence of Pub/Sub messages, disconnected users miss live events.
- When RabbitMQ or an external STOMP broker relay would be a better choice.

The plan should include:
- Backend components/classes to create or modify.
- Redis channel naming convention.
- WebSocket/STOMP subscription tracking design.
- Kafka listener behavior.
- Redis subscriber behavior.
- Configuration properties.
- Docker Compose Redis service.
- Multi-instance behavior.
- Test scenarios for one instance, multiple instances, multiple tabs same IMEI, different IMEIs, unsubscribe, and disconnect cleanup.

Use a clear structure:
- Summary
- Problem
- Chosen Solution
- Data Flow
- Backend Implementation
- Frontend Behavior
- Configuration
- Testing Plan
- Limitations and Future Improvements
```
