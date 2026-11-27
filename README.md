# Realtime Fraud Detection Engine for Instant Payments (Yape / Plin Style)
**Motor de Streaming de Eventos en Tiempo Real, Estado en Ventanas Deslizantes y Detección de Anomalías para Pagos Instantáneos en el Perú (Flujos P2P, QR y Comercios) con Arquitectura Local Zero-Billing**

## 📌 Resumen Ejecutivo
Este repositorio implementa un **motor de evaluación y detección de fraude transaccional en tiempo real** inspirado en ecosistemas de pagos instantáneos en el Perú (**Yape / Plin**), capaz de ingerir flujos continuos de transferencias P2P y pagos a comercios, mantener el estado contextual de cada usuario en memoria y emitir un puntaje de riesgo ($S \in [0, 100]$) y una decisión (`APPROVE`, `CHALLENGE`, `BLOCK`) con baja latencia.

Aborda un reto operativo crítico en redes de pagos instantáneos sin recurrir a IA generativa ni modelos pesados de *deep learning* que comprometan la latencia en procesamiento en *streaming* *CPU-first*:
- **Flujos transaccionales de alta velocidad:** Transferencias P2P continuas, pagos en comercios de proximidad (bodegas, mercados, farmacias, transporte) y flujos interbancarios/agentes en Lima y provincias, con picos horarios, quincenas y perturbaciones de red (eventos fuera de orden y duplicados).
- **Estado contextual y detección de anomalías en milisegundos:** Enriquecimiento en tiempo real con estado de remitente y destinatario, ventanas temporales deslizantes (`60s`, `5m`, `1h`, `24h`), validación cinemática de viaje imposible, estadística robusta (`MAD` / z-score modificado) y patrones en grafos de corto horizonte (cuentas mula, pitufeo/*smurfing*, toma de cuenta y rebotes rápidos en grafo).

### ¿Por qué Stream Processing + Estado Deslizante + Heurísticas Robustas?
1. **Decisión de Baja Latencia:** Evalúa transacciones en el camino crítico usando estado rápido en memoria (`Redis` *Sorted Sets* y *Hashes*) y reglas deterministas/estadísticas, evitando la sobrecarga de inferencia pesada.
2. **Precisión en Event Time e Idempotencia:** Distingue `event_time` de `processing_time`, aplica *watermarks* para eventos tardíos y deduplica reintentos por `transaction_id` ante entregas `at-least-once`.
3. **Puntaje de Riesgo Explicable:** Emite un puntaje transparente ($S \in [0, 100]$) junto con códigos explicativos (`reason_codes`) y persiste eventos históricos y alertas en **Apache Parquet / DuckDB** para auditoría forense y calibración de umbrales.

---

## 🏬 Modelo de Datos, Perfiles de Negocio y Escenarios de Fraude
El sistema opera sobre un contrato canónico de eventos (`TransactionEvent` y `FraudDecision`) generado por un **simulador estocástico gobernado por estado** calibrado a la dinámica de pagos en el Perú, con una interfaz opcional de **adaptador de ingesta real**:

| Perfil / Componente | Alcance Operativo y Dinámica | Campos Clave y Vectores de Fraude |
| :--- | :--- | :--- |
| **Billetera Móvil P2P y QR** *(estilo Yape / Plin)* | Picos en almuerzo (12:30–14:30) y salida laboral (18:00–21:30), fines de semana y quincenas; micro-pagos y transferencias en Lima y provincias. | `tx_id`, `timestamp_utc`, `sender_id`, `receiver_id`, `amount_pen`, `tx_type`, `lat`, `lon`, `device_id`, `ip_hash`. |
| **Adquirencia y Comercios de Proximidad** *(bodegas, mercados, transporte)* | Alta densidad en ventanas de abastecimiento matinal y vespertino; tickets pequeños repetitivos y ráfagas en terminales. | **Pitufeo / smurfing**, **cuentas mula** (*fan-in* / drenaje rápido), **rebotes rápidos en grafo** ($A \to B \to C \to D$). |
| **Transferencias Interbancarias y Agentes** *(banca móvil + agentes)* | Horario bancario y picos de pago de haberes; montos medios a altos con mayor impacto financiero. | **Salto geográfico imposible** (ej. San Isidro a Cusco en 8 minutos con Haversine y velocidad), **toma de cuenta** (nuevo `device_id` + monto atípico). |

---

## 📂 Organización del Repositorio

```text
realtime-fraud-detection-pe/
├── README.md                          # Visión general, arquitectura, teoría y roadmap
├── docker-compose.yml                 # Stack local: Redpanda, Redis y Grafana opcional
├── requirements.txt                   # Dependencias de Python (pydantic, redis, duckdb, pyarrow, etc.)
├── .env.example                       # Plantilla de variables de entorno
│
├── docs/                              # Especificación técnica y notas de diseño
│   ├── technical_spec.md              # Objetivo, alcance, fuentes de datos, teoría e hitos
│   └── simulator_and_rules.md         # Modelo estocástico, inyectores de fraude y reglas de score
│
├── config/                            # Perfiles de configuración
│   ├── business_profiles.yaml         # Curvas de tráfico, montos y tasas de fraude
│   └── scoring_thresholds.yaml        # Ventanas, límites de velocidad y pesos del score
│
├── data/                              # Lakehouse analítico local y datos de referencia
│   ├── reference/                     # Coordenadas aproximadas de distritos/ciudades del Perú (INEI / OSM)
│   └── warehouse/                     # Archivos Parquet particionados y base analítica DuckDB
│
├── src/                               # Código fuente
│   ├── schemas/                       # Modelos canónicos Pydantic (TransactionEvent, FraudDecision)
│   ├── simulator/                     # Generador estocástico, inyectores de fraude y adaptador real
│   ├── streaming/                     # Consumidor Redpanda/Kafka y procesador Bytewax / PySpark
│   ├── state/                         # Gestor de ventanas deslizantes (ZSET) y perfiles (Hash) en Redis
│   ├── scoring/                       # Haversine, z-score MAD, rebote en grafo y motor de decisión
│   ├── storage/                       # Escritura en Parquet / DuckDB para auditoría y consultas forenses
│   └── dashboard/                     # Interfaz en Streamlit para alertas, scores y latencia
│
└── tests/                             # Suite de pruebas automatizadas y benchmarks
    ├── test_sliding_windows.py        # Pruebas de bordes temporales y Redis ZSET
    ├── test_fraud_rules.py            # Pruebas unitarias de pitufeo, salto geográfico, ATO y mulas
    └── benchmark_latency.py           # Medición de latencia p50/p95/p99 y throughput end-to-end
