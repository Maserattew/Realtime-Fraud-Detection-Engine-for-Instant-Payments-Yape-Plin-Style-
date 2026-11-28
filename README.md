# Realtime Fraud Detection Engine for Instant Payments (Yape / Plin Style)
**Motor de Streaming de Eventos en Tiempo Real, Estado en Ventanas Deslizantes y Detección de Anomalías para Pagos Instantáneos en el Perú (Flujos P2P, QR y Comercios) con Arquitectura Local Zero-Billing**

## 📌 Resumen Ejecutivo
Este repositorio implementa un **motor de evaluación y detección de fraude transaccional en tiempo real** inspirado en ecosistemas de pagos instantáneos en el Perú (**Yape / Plin**), capaz de ingerir flujos continuos de transferencias P2P y pagos a comercios, mantener el estado contextual de cada usuario en memoria y emitir un puntaje de riesgo ($S \in [0, 100]$) y una decisión (`APPROVE`, `CHALLENGE`, `BLOCK`) con baja latencia.

Aborda un reto operativo crítico en redes de pagos instantáneos sin recurrir a IA generativa ni modelos pesados de *deep learning* que comprometan la latencia en procesamiento en *streaming* *CPU-first*:
- **Flujos transaccionales de alta velocidad:** Transferencias P2P continuas, pagos en comercios de proximidad (bodegas, mercados, farmacias, transporte) y flujos interbancarios/agentes en Lima y provincias, con picos horarios, quincenas y perturbaciones de red (eventos fuera de orden y duplicados).
- **Estado contextual y detección de anomalías en milisegundos:** Enriquecimiento en tiempo real con estado de remitente y destinatario, ventanas temporales deslizantes (`60s`, `5m`, `1h`, `24h`), validación cinemática de viaje imposible, estadística robusta (`MAD` / z-score modificado) y patrones en grafos de corto horizonte (cuentas mula, pitufeo/*smurfing*, toma de cuenta y rebotes rápidos en grafo).

### ¿Por qué Stream Processing + Estado Deslizante + Heurísticas Robustas?
1. **Decisión de Baja Latencia:** Evalúa transacciones en el camino crítico usando estado rápido en memoria (`Redis` *Sorted Sets* y *Hashes*) y reglas deterministas/estadísticas, evitando la sobrecarga de inferencia pesada.
2. **Precisión en Event Time e Idempotencia:** Distingue `event_time` de `processing_time`, aplica *watermarks* para eventos tardíos y deduplica reintentos por `tx_id` ante entregas `at-least-once`.
3. **Puntaje de Riesgo Explicable:** Emite un puntaje transparente ($S \in [0, 100]$) junto con códigos explicativos (`reason_codes`) y persiste eventos históricos y alertas en **Apache Parquet / DuckDB** para auditoría forense y calibración de umbrales.

---

## 🏬 Modelo de Datos, Perfiles de Negocio y Escenarios de Fraude
El sistema opera sobre un contrato canónico de eventos (`TransactionEvent` y `FraudDecision`) generado por un **simulador estocástico gobernado por estado** calibrado a la dinámica de pagos en el Perú, con una interfaz opcional de **adaptador de ingesta real**:

| Perfil / Componente | Alcance Operativo y Dinámica | Campos Clave y Vectores de Fraude |
| :--- | :--- | :--- |
| **Billetera Móvil P2P y QR** *(estilo Yape / Plin)* | Picos en almuerzo (12:30–14:30) y salida laboral (18:00–21:30), fines de semana y quincenas; micro-pagos y transferencias en Lima y provincias. | `tx_id`, `timestamp_utc`, `sender_id`, `receiver_id`, `amount_pen`, `currency` (`PEN`), `tx_type`, `lat`, `lon`, `device_id`, `ip_hash`. |
| **Adquirencia y Comercios de Proximidad** *(bodegas, mercados, transporte)* | Alta densidad en ventanas de abastecimiento matinal y vespertino; tickets pequeños repetitivos y ráfagas en terminales. | **Pitufeo / smurfing**, **cuentas mula** (*fan-in* / drenaje rápido), **rebotes rápidos en grafo** ($A \to B \to C \to D$). |
| **Transferencias Interbancarias y Agentes** *(banca móvil + agentes)* | Horario bancario y picos de pago de haberes; montos medios a altos con mayor impacto financiero. | **Salto geográfico imposible** (ej. San Isidro a Cusco en 8 minutos con Haversine y velocidad), **toma de cuenta** (nuevo `device_id` + monto atípico). |

---

## 🏗️ Arquitectura y plan de trabajo

La especificación técnica del repositorio define el alcance y es la fuente de
verdad de esta arquitectura. El sistema se implementa en **4 fases, una por cada
hito**:

```text
Simulador sintético / adaptador real opcional
                 │ TransactionEvent
                 ▼
      Redpanda (transactions.raw)
                 │
        Kafka consumer worker
          ├── Redis: estado y ventanas
          ├── Motor de reglas: score y reason_codes
          └── transactions.decisions
                    ├── Parquet + DuckDB
                    ├── Grafana: métricas y alertas
                    └── Streamlit: análisis de decisiones
```

Los componentes se ejecutan localmente con Docker Compose. Las ventanas se
basan en `event_time`; Redis conserva estado operacional, y Parquet/DuckDB
almacena el histórico analítico. El puntaje será de 0 a 100 y cada decisión
incluirá `reason_codes`. El adaptador de ingesta real es una opción desacoplada,
no una integración con servicios bancarios de producción.

### Fases (hitos de la especificación)

Cada fase corresponde a un hito de la especificación técnica. El detalle,
entregables, criterios de aceptación y estado está en
[`docs/phases/`](docs/phases/). La arquitectura completa está en
[`docs/architecture.md`](docs/architecture.md).

1. **Entorno base y simulador de tráfico** — completado y verificado.
2. **Estado en tiempo real y ventanas deslizantes** — completado y verificado localmente.
3. **Motor de reglas, scoring y decisión** — completado y probado con escenarios sintéticos.
4. **Persistencia histórica, benchmarks y tablero** — completado y verificado localmente.

Documentación: [Hito 1](docs/phases/fase-1-entorno-y-simulador.md) ·
[Hito 2](docs/phases/fase-2-estado-y-ventanas.md) ·
[Hito 3](docs/phases/fase-3-reglas-y-scoring.md) ·
[Hito 4](docs/phases/fase-4-persistencia-benchmarks-tablero.md).

Para una explicación de principio a fin, consulta la
[guía general del proyecto](docs/guia-general-del-proyecto.md).

## 📂 Organización del Repositorio

```text
realtime-fraud-detection-pe/
├── README.md                          # Visión general, arquitectura, teoría y roadmap
├── docker-compose.yml                 # Redpanda, Redis, Prometheus y Grafana
├── requirements.txt                   # Dependencias Python
├── requirements-dev.txt               # Pruebas y lint
├── .env.example                       # Plantilla de variables de entorno
│
├── docs/                              # Arquitectura y documentación por hito
│   ├── architecture.md                # Componentes, responsabilidades y flujo
│   └── phases/                        # Cuatro documentos, uno por fase/hito
│
├── config/                            # Perfiles de negocio
│   ├── business_profiles.yaml         # Curvas de tráfico, montos y tasas de fraude
│   ├── scoring_thresholds.yaml        # Pesos y umbrales de señales de fraude
│
├── src/                               # Código fuente
│   ├── schemas/                       # Contratos canónicos
│   ├── simulator/                     # Generación sintética y productor a Redpanda
│   ├── state/                         # Ventanas Redis y perfiles contextuales
│   ├── streaming/                     # Worker Kafka, scoring y decisiones
│   ├── scoring/                       # Señales de fraude y score explicable
│   ├── storage/                       # Archivado idempotente DuckDB/Parquet
│   ├── benchmark/                     # Métricas end-to-end con ground truth
│   ├── dashboard/                     # Vista analítica Streamlit
│   └── observability/                 # Métricas Prometheus
│
└── tests/                             # Pruebas automatizadas
    ├── test_schemas.py                # Validación de contratos canónicos
    ├── test_simulator.py              # Generación y escenarios sintéticos
    ├── test_producer.py               # Publicación y manejo de errores
    ├── test_windows.py                # Ventanas Redis e idempotencia
    ├── test_scoring.py                # Señales y escenarios de fraude
    ├── test_archive.py                # DuckDB, Parquet y dashboard
    └── test_streaming_processor.py   # Decisiones, validación y cola de errores
```

La especificación de alcance y el plan de trabajo son el documento
[`Especificación Técnica - Motor de Detección de Fraude en Pagos Instantáneos.md`](./Especificación%20Técnica%20-%20Motor%20de%20Detección%20de%20Fraude%20en%20Pagos%20Instantáneos.md).
Las cuatro fases/hitos están implementadas; sus entregables, estado y evidencia
se detallan en [`docs/phases/`](docs/phases/).
