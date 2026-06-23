# Eje-AOO-ARSW — EDA with Redis Streams (Java)

Event-Driven Architecture exercise using **Redis Streams** as the event broker and **Java** with the **Jedis** client.

## Glossary / Index

| Term | Section |
|---|---|
| [Architecture](#architecture) | [Architecture](#architecture) |
| [Requirements](#requirements) | [Requirements](#requirements) |
| [Compile](#1-compile) | [1. Compile](#1-compile) |
| [Start Redis](#2-start-redis) | [2. Start Redis](#2-start-redis) |
| [Reset (start from scratch)](#3-reset-optional--start-from-scratch) | [3. Reset](#3-reset-optional--start-from-scratch) |
| [Create stream and group](#4-create-stream-and-group) | [4. Create stream and group](#4-create-stream-and-group) |
| [Publish events](#5-publish-events) | [5. Publish events](#5-publish-events) |
| [Fault tolerance demo](#6-fault-tolerance-demo) | [6. Fault tolerance demo](#6-fault-tolerance-demo) |
| [Real-time consumer](#7-real-time-consumer-optional) | [7. Real-time consumer](#7-real-time-consumer-optional) |
| [Project Structure](#project-structure) | [Project Structure](#project-structure) |
| [Technologies](#technologies) | [Technologies](#technologies) |

---

## Architecture

```
TransferenciaProducer ──XADD──> Redis Stream ──XREADGROUP──> TransferenciaConsumer
                                  (banco.transferencias, group: consumidores)
```

- **Producer**: publishes `TransferenciaCreada` events to the stream.
- **Consumer**: reads events from the `consumidores` group, processes them, and acknowledges with `XACK`.
- **Fault tolerance demo**: simulates a consumer crash (reads without `XACK`), detects the pending event with `XPENDING`, and reassigns it with `XCLAIM`.

## Requirements

- Java 21+
- Maven 3.9+
- Docker (for Redis 7)

## How to Run

### 1. Compile

```bash
mvn clean compile
```

### 2. Start Redis

```bash
docker run --name redis-eda -p 6379:6379 -d redis:7
```

If the container already exists:

```bash
docker start redis-eda
```

### 3. Reset (optional — start from scratch)

```bash
mvn exec:java "-Dexec.mainClass=co.edu.escuelaing.eda.SetupUtil" "-Dexec.args=reset"
```

Deletes the `banco.transferencias` stream along with all its events and groups.

### 4. Create stream and group

```bash
mvn exec:java "-Dexec.mainClass=co.edu.escuelaing.eda.SetupUtil"
```

Creates the `banco.transferencias` stream and the `consumidores` group.

### 5. Publish events

```bash
mvn exec:java "-Dexec.mainClass=co.edu.escuelaing.eda.producer.TransferenciaProducer"
```

Publishes 3 sample `TransferenciaCreada` events.

### 6. Fault tolerance demo

```bash
mvn exec:java "-Dexec.mainClass=co.edu.escuelaing.eda.RecoveryDemo"
```

Runs the complete cycle: normal consumption → simulate crash → detect pending → reclaim event → show final state.

### 7. Real-time consumer (optional)

```bash
mvn exec:java "-Dexec.mainClass=co.edu.escuelaing.eda.consumer.TransferenciaConsumer"
```

## Project Structure

```
src/main/java/co/edu/escuelaing/eda/
├── config/RedisConfig.java           # Redis connection pool
├── model/TransferenciaEvent.java     # Event model
├── producer/TransferenciaProducer.java  # Publishes events to the stream
├── consumer/TransferenciaConsumer.java  # Consumes events from the group
├── SetupUtil.java                    # Creates/resets stream and group
└── RecoveryDemo.java                 # Crash and recovery demo
```

## Technologies

- **Java 21** — JDK
- **Maven 3.9** — Build and dependency management
- **Jedis 5.2.0** — Redis client for Java
- **Docker** — Redis 7 container
- **Redis Streams** — Event broker
