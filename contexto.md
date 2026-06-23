## Diapositiva 1 — Portada
**Arquitecturas orientadas por eventos**
Ing. Rodrigo Gualtero
ARSW - 2026i

---

## Diapositiva 2 — Esquema base de arquitectura orientada por eventos
*Primero se piensa en eventos de negocio; luego en servicios que reaccionan a esos eventos.*

**EDA + Redis**

**Componentes del diagrama:**
- **Servicio A – Transferencias** → Event Broker / Bus
- **Servicio B – Créditos** → Event Broker / Bus
- **Event Broker / Bus** (Redis Streams, Kafka, RabbitMQ)
- → **Servicio C – Antifraude**
- → **Servicio D – Notificaciones**
- → **Analítica / Auditoría – Consumidor pasivo**

*Publican eventos* | *Consumen eventos sin acoplarse al productor*

> **Un servicio no "llama" directamente a todos los demás. Publica un hecho que ya ocurrió y otros servicios reaccionan.**

---

## Diapositiva 3 — Vocabulario mínimo para pensar en eventos
*Cada término ayuda a diseñar límites claros entre servicios.*

**EDA + Redis**

| Término | Definición |
|---|---|
| **Evento** | Hecho que ya ocurrió. Ej.: TransferenciaCreada |
| **Productor** | Servicio que publica el evento. No sabe quién lo consumirá. |
| **Consumidor** | Servicio que reacciona al evento. Puede escalarse en grupo. |
| **Broker** | Infraestructura que recibe, ordena y entrega eventos. |
| **Stream / Topic** | Canal lógico por tipo de evento. Ej.: banco.transferencias |
| **Idempotencia** | Procesar dos veces sin duplicar efectos de negocio. |

---

## Diapositiva 4 — Flujo típico: "publicar → persistir → consumir → confirmar"
*El diseño debe contemplar errores, reintentos y trazabilidad.*

**EDA + Redis**

**Flujo:**
API recibe solicitud → Productor crea evento → Broker guarda en stream → Consumidor procesa el evento → ACK confirma lectura

> **Diseño para fallos: si un consumidor cae, el evento debe seguir disponible. Por eso Redis Streams es más adecuado para flujos confiables que Pub/Sub simple.**

---

## Diapositiva 5 — Redis en la arquitectura: Streams + grupos de consumidores
*Redis funciona como broker liviano para eventos con retención y confirmación.*

**EDA + Redis**

**Diagrama:**
- **API Transferencias** (XADD evento) → Redis Streams
- **API Créditos** (XADD evento) → Redis Streams
- **Redis Streams** contiene:
  - `stream: banco.transferencias`
  - `consumer group: fraude-group`
  - `consumer group: notif-group`
- → **Antifraude** (XREADGROUP + ACK)
- → **Notificaciones** (XREADGROUP + ACK)

> **Cada grupo ve su propia "copia lógica" del stream: Antifraude puede procesar el evento y Notificaciones también, sin competir entre sí.**

---

## Diapositiva 6 — Ejemplo: Banco y una transferencia creada
*Evento de negocio pequeño, claro y trazable.*

**EDA + Redis**

### Evento
```json
TransferenciaCreada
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

### Reglas de diseño
- Nombre en pasado: el hecho ya ocurrió.
- Payload suficiente para consumir sin consultar todo.
- eventId único para idempotencia.
- createdAt para auditoría y orden lógico.
- Versionar cuando cambie el contrato.

---

## Diapositiva 7 — Paso 1: levantar Redis y crear el stream
*Ejemplo rápido con Docker y redis-cli.*

**EDA + Redis**

```bash
# 1. Levantar Redis
docker run --name redis-eda -p 6379:6379 -d redis:7

# 2. Entrar al cliente
docker exec -it redis-eda redis-cli

# 3. Crear grupos de consumidores
XGROUP CREATE banco.transferencias fraude-group $ MKSTREAM
XGROUP CREATE banco.transferencias notif-group $
```

**Qué se obtiene:** Un stream persistente llamado `banco.transferencias` y dos grupos independientes. Cada grupo tendrá su propio control de lectura y confirmación.

---

## Diapositiva 8 — Paso 2: publicar eventos con XADD
*XADD agrega un evento al final del stream y devuelve un ID.*

**EDA + Redis**

```bash
XADD banco.transferencias * \
  eventType TransferenciaCreada \
  eventId evt-1001 \
  transferId tr-987 \
  amount 150000 \
  currency COP

# Ver eventos publicados
XRANGE banco.transferencias - +
```

### Lectura del resultado
Redis asigna un ID similar a:
`1719148500000-0`

Ese ID permite recuperar, ordenar y rastrear el evento dentro del stream.

**Diagrama:** Productor XADD → Stream persistente

---

## Diapositiva 9 — Paso 3: consumir en grupo y confirmar con ACK
*Un consumidor procesa mensajes pendientes para su grupo.*

**EDA + Redis**

```bash
# Consumidor 1 del grupo antifraude
XREADGROUP GROUP fraude-group consumidor-1 COUNT 1 BLOCK 5000 \
  STREAMS banco.transferencias >

# Confirmar que el evento fue procesado
XACK banco.transferencias fraude-group 1719148500000-0

# Revisar pendientes si algo falló
XPENDING banco.transferencias fraude-group
```

### Interpretación
- `">"` pide eventos nuevos para ese grupo.
- Si el consumidor cae antes del ACK, el evento queda pendiente.
- Otro consumidor puede reclamarlo y reintentarlo.
- ACK no borra el evento; solo confirma el avance del grupo.

---

## Diapositiva 10 — Redis Pub/Sub vs Redis Streams
*La elección depende de si se necesita confiabilidad y reprocesamiento.*

**EDA + Redis**

| **Pub/Sub** | **Streams** |
|---|---|
| Mensajería instantánea. Si el consumidor no está conectado, pierde el mensaje. Útil para señales efímeras. | Registro persistente de eventos con IDs, grupos de consumidores, pendientes, ACK y posibilidad de reprocesar. |

> **Para arquitectura orientada por eventos de negocio, la opción recomendada en este ejemplo es Redis Streams.**

---

## Diapositiva 11 — Buenas prácticas para cerrar el diseño
*Checklist antes de llevar el patrón a producción.*

**EDA + Redis**

- Definir nombres de eventos en pasado y con versión: `TransferenciaCreada.v1`.
- Garantizar idempotencia: usar `eventId` y llaves únicas de negocio.
- Separar grupos de consumidores por responsabilidad.
- Registrar errores y crear estrategia de reintentos / dead-letter stream.
- Monitorear latencia, pendientes por grupo y tamaño del stream.
- Documentar contratos de eventos como parte de la arquitectura.

> **Actividad sugerida: agregar un tercer consumidor "auditoria-group" que guarde cada TransferenciaCreada y simular la caída de un consumidor antes del XACK.**