# Fase 2 — Hito 2: Estado en tiempo real y ventanas deslizantes

**Estado:** Completado y verificado localmente

## Meta

Consumir las transacciones de Redpanda, deduplicar idempotentemente por `tx_id`
y mantener en Redis el estado contextual de remitentes y destinatarios.

## Trabajo previsto

- Implementar el flujo de ingesta con Bytewax (o la alternativa de streaming
  elegida conforme a la especificación).
- Añadir tópico de transacciones crudas y cola de errores para esquemas inválidos.
- Mantener en Redis dispositivo habitual, última ubicación y timestamp,
  contadores rápidos y ventanas de `60s`, `5m`, `1h` y `24h`.
- Usar `event_time`, definir watermarks y política de eventos tardíos.
- Manejar duplicados, eventos fuera de orden y reintentos sin doble efecto.

## Decisiones de implementación

- Consumidor Kafka en Python con `kafka-python`, particionado por remitente,
  commit manual y procesamiento idempotente. Esta alternativa ligera evita
  incorporar una dependencia de motor de streaming que no aporta valor a este
  hito; el contrato de eventos y el estado son independientes del consumidor.
- Redis Lua aplica deduplicación, watermark y actualización de índices en una
  operación atómica.
- Ventanas inclusivas `[event_time - duración, event_time]`; tardanza permitida
  de cinco minutos respecto al mayor tiempo de evento observado por cuenta.
- Los eventos inválidos y fuera de la tolerancia se publican en
  `transactions.errors`; los duplicados se ignoran de forma idempotente.
- Las consultas de ventanas se agrupan con Redis pipeline para reducir los
  viajes de red por evento; ubicación reciente y timestamp de esa ubicación se
  guardan separados del timestamp de actividad más reciente.

## Criterios de aceptación

- [x] Las ventanas devuelven datos correctos en los límites inclusivos de 60s,
  5m, 1h y 24h, utilizando `event_time`.
- [x] Un duplicado con el mismo `tx_id` no actualiza dos veces el estado.
- [x] El esquema inválido y los eventos tardíos se publican en
  `transactions.errors` con metadatos de origen.
- [x] Pruebas automatizadas cubren ventanas, tardanza, perfiles y
  idempotencia.
- [x] La integración real Redpanda → worker → Redis ignoró el duplicado y
  envió el evento inválido y el tardío al tópico de errores.
- [x] Latencia local de `apply_event` con lectura de ventanas: p50 **2.257 ms**,
  p95 **2.890 ms**, máximo observado **13.716 ms** en una muestra de 100 eventos.

## Ejecución local

```powershell
docker compose up -d
python -m src.streaming.processor
```

El worker se queda consumiendo en primer plano; configura brokers, topics,
grupo, Redis y tardanza mediante argumentos CLI o variables de entorno. Los
topics de entrada y errores se crean si todavía no existen.
