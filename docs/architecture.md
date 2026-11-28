# Arquitectura del motor de detección de fraude

## Objetivo

Procesar transacciones de pagos instantáneos con baja latencia y emitir una
decisión explicable (`APPROVE`, `CHALLENGE` o `BLOCK`) con un puntaje de riesgo
de 0 a 100. El entorno de referencia es local y de costo cero.

## Componentes y responsabilidades

| Componente | Responsabilidad |
| --- | --- |
| Simulador / adaptador | Generar eventos de prueba gobernados por estado o traducir una fuente externa al contrato canónico. |
| Contratos (`src/schemas`) | Validar y normalizar eventos y decisiones en los límites del sistema. |
| Redpanda | Transporte compatible con Kafka, particionado de transacciones por remitente y desacoplamiento de productores/consumidores. |
| Consumidor de streaming | Consumir Kafka con commit manual; validar eventos, aplicar estado idempotente y enrutar errores. |
| Redis | Estado operacional de baja latencia: deduplicación, perfiles y ventanas temporales. |
| Motor de reglas | Calcular señales, puntaje y `reason_codes` sin ocultar el motivo de la decisión. |
| Parquet / DuckDB | Persistir decisiones y eventos para auditoría y consultas locales. |
| Grafana | Observar métricas operativas y alertas en tiempo real. |
| Streamlit | Consultar alertas, puntajes y detalle de transacciones. |

## Flujo de datos

```mermaid
flowchart LR
    P[Simulador o adaptador] -->|TransactionEvent| K[Redpanda]
    K --> W[Worker Kafka Python + reglas]
    W --> R[(Redis)]
    R --> W
    W -->|FraudDecision| O[Redpanda: decisiones]
    O --> A[Sink Kafka]
    A --> D[Parquet / DuckDB]
    D --> U[Streamlit: análisis]
    O --> U
    W --> G[Grafana: métricas]
```

1. El productor entrega un `TransactionEvent` validado.
2. El procesador deduplica por `tx_id` y evalúa por `timestamp_utc` (tiempo de
   evento), no solo por el momento de recepción.
3. Redis mantiene el estado acotado necesario para las reglas y ventanas.
4. El motor de scoring calcula el puntaje, genera `reason_codes` y publica la
   decisión en `transactions.decisions`.
5. El sink persiste decisiones y etiquetas de prueba en DuckDB y Parquet; los
   tableros consultan el histórico y las métricas operativas.

## Decisiones de diseño

- **Contratos en los límites:** fechas con zona horaria se normalizan a UTC;
  importes y coordenadas se validan antes de entrar al flujo.
- **Entrega al menos una vez:** `tx_id` es la clave idempotente. El procesador
  debe registrar la transacción como procesada de forma consistente con su
  actualización de estado.
- **Tiempo de evento:** las ventanas se basan en `timestamp_utc`; se aceptan
  eventos hasta cinco minutos detrás del watermark por cuenta y se enrutan
  eventos más tardíos a `transactions.errors`.
- **Estado operacional separado del histórico:** Redis no sustituye el
  almacenamiento durable; Parquet/DuckDB servirá para auditoría.
- **Reglas explicables:** cada señal que afecte el puntaje debe poder reflejarse
  en `reason_codes`. Umbrales y pesos se externalizarán en configuración.
- **Despliegue local:** Docker Compose levanta Redpanda, Redis, Prometheus y
  Grafana. El worker, el sink y Streamlit se ejecutan como procesos Python.
  Las reglas y contratos tienen pruebas automatizadas; las integraciones con
  Redis/Kafka se verifican localmente.
- **Procesamiento en el Hito 2:** el worker Kafka en Python utiliza commit
  manual coordinado con el estado Redis idempotente. El diseño mantiene el
  contrato canónico independiente de la tecnología de consumo.

## Secuencia de implementación

| Fase / hito | Resultado | Estado |
| --- | --- | --- |
| 1. Entorno base y simulador de tráfico | Docker Compose, contratos canónicos y productor sintético con escenarios trazables. | Completado y verificado |
| 2. Estado en tiempo real y ventanas deslizantes | Redis, deduplicación idempotente y ventanas por `event_time` con tardanza controlada. | Completado y verificado localmente |
| 3. Motor de reglas, scoring y decisión | Señales de fraude, score ponderado y decisiones explicables en el tópico de salida. | Completado y probado |
| 4. Persistencia histórica, benchmarks y tablero | Parquet/DuckDB, medición p50/p95/p99 y throughput, y dashboard local. | Completado y verificado localmente |

El alcance y registro de cada fase se mantiene en `docs/phases/`; esta división
corresponde exactamente a los cuatro hitos de la especificación técnica.
