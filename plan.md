# Plan de Actividad: EDA con Redis Streams (Java)

---

## Glosario / Índice

| Término | Sección |
|---|---|
| [Arquitectura Orientada a Eventos (EDA)](#1-introducción) | [1. Introducción](#1-introducción) |
| [Propósito del proyecto](#propósito-del-proyecto) | [1.1](#propósito-del-proyecto) |
| [¿Por qué EDA con Redis Streams?](#por-qué-eda-con-redis-streams) | [1.2](#por-qué-eda-con-redis-streams) |
| [Herramientas](#2-herramientas-utilizadas) | [2. Herramientas utilizadas](#2-herramientas-utilizadas) |
| [Docker](#docker) | [2.1](#docker) |
| [Redis / Redis Streams](#redis) | [2.2](#redis) |
| [Comandos Redis (XADD, XREADGROUP, XACK, XPENDING, XCLAIM, XLEN)](#redis) | [2.2](#redis) |
| [Maven](#maven) | [2.3](#maven) |
| [Jedis](#jedis-cliente-java-para-redis) | [2.4](#jedis-cliente-java-para-redis) |
| [Estructura del proyecto](#estructura-del-proyecto) | [3.1](#estructura-del-proyecto) |
| [RedisConfig.java — Pool de conexiones](#redisconfigjava--conexión-a-redis) | [3.2](#redisconfigjava--conexión-a-redis) |
| [TransferenciaEvent.java — Modelo del evento](#transferenciaeventjava--modelo-del-evento) | [3.3](#transferenciaeventjava--modelo-del-evento) |
| [TransferenciaProducer.java — Productor](#transferenciaproducerjava--publicador-de-eventos) | [3.4](#transferenciaproducerjava--publicador-de-eventos) |
| [TransferenciaConsumer.java — Consumidor](#transferenciaconsumerjava--consumidor) | [3.5](#transferenciaconsumerjava--consumidor) |
| [SetupUtil.java — Inicialización](#setuputiljava--inicialización-de-la-infraestructura) | [3.6](#setuputiljava--inicialización-de-la-infraestructura) |
| [RecoveryDemo.java — Demo tolerancia a fallos](#recoverydemojava--demostración-de-tolerancia-a-fallos) | [3.7](#recoverydemojava--demostración-de-tolerancia-a-fallos) |
| [Reset — empezar desde cero](#paso-0-opcional--empezar-desde-cero) | [4.0](#paso-0-opcional--empezar-desde-cero) |
| [Flujo completo (pasos 0–6)](#4-flujo-completo-paso-a-paso) | [4. Flujo completo: paso a paso](#4-flujo-completo-paso-a-paso) |
| [Conceptos EDA demostrados](#5-qué-demuestra-este-proyecto) | [5. ¿Qué demuestra este proyecto?](#5-qué-demuestra-este-proyecto) |
| [Evidencia](#6-evidencia) | [6. Evidencia](#6-evidencia) |

---

## 1. Introducción

### Propósito del proyecto

Este proyecto implementa una **Arquitectura Orientada a Eventos (EDA)** usando **Redis Streams** como broker de eventos y **Java** como lenguaje de programación. El objetivo es demostrar cómo distintos servicios pueden comunicarse de forma **desacoplada** mediante eventos, sin necesidad de que un servicio conozca o llame directamente a otro.

El dominio elegido es un **sistema bancario** donde ocurren transferencias. Cuando se crea una transferencia, se publica un evento `TransferenciaCreada` en un stream de Redis. Un **consumidor** reacciona a ese evento procesándolo y confirmándolo con `XACK`.

Además del flujo normal, el proyecto demuestra **tolerancia a fallos**: si un consumidor se cae antes de confirmar (`XACK`), el evento queda como **pendiente** y puede ser **reclamado** por otro consumidor mediante `XCLAIM`.

### ¿Por qué EDA con Redis Streams?

| Problema | Solución con EDA + Redis Streams |
|---|---|
| Acoplamiento entre servicios | Los servicios se comunican mediante eventos, no mediante llamadas directas |
| Pérdida de mensajes por caídas | Redis Streams persiste los eventos y permite confirmación explícita (`XACK`) |
| Reprocesamiento necesario | Los eventos quedan registrados y pueden releerse |
| Reprocesamiento de fallos | Eventos no confirmados quedan pendientes y pueden reasignarse |

---

## 2. Herramientas utilizadas

### Docker

Docker permite ejecutar Redis sin instalarlo directamente en el sistema operativo. Se usa un contenedor con Redis 7:

```bash
docker run --name redis-eda -p 6379:6379 -d redis:7
```

- `--name redis-eda`: nombre del contenedor.
- `-p 6379:6379`: mapea el puerto 6379 del contenedor al puerto 6379 del host.
- `-d redis:7`: ejecuta en segundo plano la imagen oficial de Redis versión 7.

### Redis

Redis es un almacén de datos en memoria que ofrece **Redis Streams**, una estructura de datos similar a un registro de eventos (append-only log). Cada evento tiene un ID único (timestamp-sequential) y un conjunto de pares clave/valor.

**Comandos Redis que se utilizan:**

| Comando | Propósito |
|---|---|
| `XGROUP CREATE` | Crea un stream y un grupo de consumidores |
| `XADD` | Agrega un evento al final del stream |
| `XREADGROUP` | Lee eventos desde un grupo de consumidores |
| `XACK` | Confirma que un evento fue procesado |
| `XPENDING` | Lista eventos pendientes (leídos pero no confirmados) |
| `XCLAIM` | Transfiere la propiedad de un evento pendiente a otro consumidor |
| `XLEN` | Cuenta los eventos en el stream |

### Maven

Maven es la herramienta de construcción y gestión de dependencias. El proyecto usa:

- **Jedis 5.2.0**: cliente Java para Redis.
- **Java 21**: JDK para compilar y ejecutar.

Para ejecutar clases específicas se usa el plugin `exec-maven-plugin`:

```bash
mvn exec:java -Dexec.mainClass="co.edu.escuelaing.eda.producer.TransferenciaProducer"
```

### Jedis (cliente Java para Redis)

Jedis es una biblioteca liviana que envuelve los comandos de Redis en métodos Java. En este proyecto se usa para:

- `jedis.xadd(stream, null, mapaCampos)` — publicar evento.
- `jedis.xreadGroup(grupo, consumidor, params, streams)` — leer eventos pendientes.
- `jedis.xack(stream, grupo, id)` — confirmar procesamiento.
- `jedis.xpending(stream, grupo)` — consultar pendientes.
- `jedis.xclaim(stream, grupo, consumidor, tiempo, params, ids)` — reclamar evento huérfano.

---

## 3. Explicación del código: cada clase y por qué existe

### Estructura del proyecto

```
src/main/java/co/edu/escuelaing/eda/
├── config/
│   └── RedisConfig.java
├── model/
│   └── TransferenciaEvent.java
├── producer/
│   └── TransferenciaProducer.java
├── consumer/
│   └── TransferenciaConsumer.java
├── SetupUtil.java
└── RecoveryDemo.java
```

### `RedisConfig.java` — Conexión a Redis

**Propósito**: Centralizar la conexión a Redis usando un pool de conexiones (`JedisPool`). Esto evita crear y destruir conexiones constantemente, mejora el rendimiento y simplifica el código de todas las demás clases.

```java
static {
    JedisPoolConfig config = new JedisPoolConfig();
    config.setMaxTotal(10);
    config.setMaxIdle(5);
    pool = new JedisPool(config, "localhost", 6379);
}
```

**¿Por qué un pool?** Porque abrir una conexión TCP a Redis en cada operación es costoso. El pool mantiene un conjunto de conexiones reutilizables.

### `TransferenciaEvent.java` — Modelo del evento

**Propósito**: Representar el evento de dominio `TransferenciaCreada` con todos sus atributos (eventId, transferId, from, to, amount, currency, createdAt). Incluye métodos para convertir a `Map<String, String>` (formato que entiende Redis) y desde ese mapa.

**¿Por qué un modelo?** Para tener un objeto tipado con el que trabajar en Java, en lugar de manipular mapas crudos en todo el código. Sigue el patrón del payload definido en el contexto:

```json
{
  "eventId": "evt-1001",
  "transferId": "tr-987",
  "from": "cta-101",
  "to": "cta-202",
  "amount": "150000",
  "currency": "COP",
  "createdAt": "2026-06-23T10:15:00"
}
```

**Reglas de diseño aplicadas:**
- Nombre del evento en pasado (`TransferenciaCreada`), indicando que el hecho ya ocurrió.
- `eventId` único para permitir idempotencia.
- `createdAt` para auditoría y orden lógico.
- Payload suficiente para que el consumidor no necesite consultar otros servicios.

### `TransferenciaProducer.java` — Publicador de eventos

**Propósito**: Publicar eventos `TransferenciaCreada` en el stream `banco.transferencias` usando `XADD`. Es el **Servicio A – Transferencias** del diagrama arquitectónico.

```java
StreamEntryID eventId = jedis.xadd(STREAM, (StreamEntryID) null, event.toMap());
```

**¿Por qué el productor es independiente?** En EDA, el productor no sabe quién ni cuántos consumidores procesarán el evento. Simplemente publica el hecho y se desentiende. Esto es el núcleo del desacoplamiento.

**¿Por qué `(StreamEntryID) null`?** Le decimos a Redis que genere un ID automático basado en timestamp, que permite ordenar los eventos cronológicamente.

### `TransferenciaConsumer.java` — Consumidor

**Propósito**: Consumir eventos del grupo `consumidores` usando `XREADGROUP` y procesarlos. Puede funcionar en dos modos:
- `autoAck=true`: confirma cada evento automáticamente (`XACK`).
- `autoAck=false`: lee el evento pero **no** lo confirma (simula una caída).

```java
XReadGroupParams params = XReadGroupParams.xReadGroupParams().count(1).block(5000);
List<Map.Entry<String, List<StreamEntry>>> result = jedis.xreadGroup(
        GROUP, consumerName, params,
        Map.of(STREAM, StreamEntryID.UNRECEIVED_ENTRY));
```

**¿Por qué `UNRECEIVED_ENTRY`?** Es el equivalente al `>` en redis-cli: le dice a Redis que entregue solo eventos que no han sido entregados a ningún consumidor de este grupo.

**¿Por qué un solo consumidor?** Para mantener el proyecto simple y enfocado en el concepto EDA base: un productor publica, un consumidor procesa. El proyecto se puede extender fácilmente agregando más consumidores y grupos.

### `SetupUtil.java` — Inicialización de la infraestructura

**Propósito**: Crear el stream `banco.transferencias` y el grupo `consumidores`. También permite resetear el stream para empezar desde cero.

```java
jedis.xgroupCreate(STREAM, "consumidores", StreamEntryID.LAST_ENTRY, true);
```

**¿Por qué `LAST_ENTRY`?** Indica que los grupos empiezan a leer desde el final del stream (solo eventos futuros), ignorando eventos anteriores a su creación.

**¿Por qué `true` (MKSTREAM)?** Crea el stream automáticamente si no existe.

### `RecoveryDemo.java` — Demostración de tolerancia a fallos

**Propósito**: Ejecutar el flujo completo de consumo normal, simulación de caída y recuperación, todo en un solo programa:

1. **Consumo normal**: 3 eventos leídos y confirmados con `XACK`.
2. **Simular caída**: 1 evento leído pero **no** confirmado (el consumidor `consumidor-audit-2` "cae").
3. **Publicar evento extra**: para demostrar que el stream sigue activo.
4. **XPENDING**: muestra el evento pendiente.
5. **XCLAIM**: un tercer consumidor (`consumidor-audit-3`) reclama el evento huérfano.
6. **XACK**: confirma el evento reclamado.
7. **Estado final**: muestra que el stream conserva todos los eventos (`XLEN` = 4, pendientes = 0).

**¿Por qué es importante la tolerancia a fallos?** En un sistema distribuido, los consumidores pueden caer en cualquier momento. Sin confirmación explícita, se perderían eventos. Con `XACK`, Redis sabe qué eventos están pendientes y pueden ser reasignados.

---

## 4. Flujo completo: paso a paso

### Paso 0: Resetear (opcional — empezar desde cero)

Si ya hay ejecuciones anteriores y quieres limpiar todo el stream, grupos y eventos:

```bash
# Eliminar el stream completo
mvn exec:java -Dexec.mainClass="co.edu.escuelaing.eda.SetupUtil" -Dexec.args="reset"
```

Salida esperada:

```
[Reset] Stream eliminado: banco.transferencias
[Reset] Todos los grupos y eventos han sido borrados.
```

Después de resetear, ejecuta el **Paso 3** para recrear el stream y los grupos.

### Paso 1: Compilar el proyecto

```bash
mvn clean compile
```

Descarga dependencias (Jedis) y compila las 6 clases.

### Paso 2: Levantar Redis con Docker

```bash
docker run --name redis-eda -p 6379:6379 -d redis:7
```

Si el contenedor ya existe de una sesión anterior:

```bash
docker start redis-eda
```

Verificar:

```bash
docker ps
```

### Paso 3: Inicializar stream y grupos

```bash
mvn exec:java -Dexec.mainClass="co.edu.escuelaing.eda.SetupUtil"
```

Salida esperada:

```
[Setup] Stream creado: banco.transferencias
[Setup] Grupo creado: consumidores
```

### Paso 4: Publicar eventos

```bash
mvn exec:java -Dexec.mainClass="co.edu.escuelaing.eda.producer.TransferenciaProducer"
```

Publica 3 transferencias en el stream. Salida esperada:

```
[Producer] Publicado: TransferenciaCreada{eventId='evt-1001', ...} -> id=1782234426586-0
[Producer] Publicado: TransferenciaCreada{eventId='evt-1002', ...} -> id=1782234435778-0
[Producer] Publicado: TransferenciaCreada{eventId='evt-1003', ...} -> id=1782234448611-0
```

### Paso 5: Ejecutar el demo de tolerancia a fallos

```bash
mvn exec:java -Dexec.mainClass="co.edu.escuelaing.eda.RecoveryDemo"
```

Este único comando ejecuta el ciclo completo:

```
=== PASO 5: Consumo normal con ACK ===
  Leído: evt-1001 (1782234426586-0)
  ACK: 1782234426586-0 ✓
  Leído: evt-1002 (1782234435778-0)
  ACK: 1782234435778-0 ✓
  Leído: evt-1003 (1782234448611-0)
  ACK: 1782234448611-0 ✓

=== PASO 6: Simular caída (leer sin ACK) ===
  Leído (sin ACK): evt-1002 (1782234435778-0)
  ⚠ No se ejecutó XACK (simulando caída)

=== PASO 7: Verificar pendientes ===
  Total pendientes: 1
  ID=1782234435778-0 | Consumidor=consumidor-2 | Tiempo=0 ms | Intentos=1

=== PASO 9: Reclamar evento huérfano ===
  Evento reclamado por consumidor-3: 1782234435778-0
  ACK después de reclamar ✓

=== PASO 11: Estado final ===
  Eventos en stream: 4
  Pendientes finales: 0
```

### Paso 6 (opcional): Ejecutar el consumidor en tiempo real

En una terminal, ejecutar el consumidor para que escuche eventos:

```bash
mvn exec:java "-Dexec.mainClass=co.edu.escuelaing.eda.consumer.TransferenciaConsumer"
```

En otra terminal, publicar más eventos:

```bash
mvn exec:java "-Dexec.mainClass=co.edu.escuelaing.eda.producer.TransferenciaProducer"
```

El consumidor recibirá los nuevos eventos y los confirmará automáticamente.

---

## 5. ¿Qué demuestra este proyecto?

| Concepto EDA | Cómo se demuestra |
|---|---|
| **Desacoplamiento** | El productor no conoce al consumidor |
| **Eventos como hechos** | `TransferenciaCreada` representa un hecho ya ocurrido |
| **Persistencia de eventos** | Redis Streams almacena los eventos incluso después del ACK |
| **Consumo con confirmación** | `XREADGROUP` + `XACK` asegura procesamiento confiable |
| **Tolerancia a fallos** | `XPENDING` detecta eventos no confirmados; `XCLAIM` los reasigna |
| **Idempotencia potencial** | `eventId` permite detectar y evitar duplicados |

---

## 6. Evidencia

![Ejecución del proyecto](images/image.png)
