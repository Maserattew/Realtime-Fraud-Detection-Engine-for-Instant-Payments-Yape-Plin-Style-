# Fase 4 — Hito 4: Persistencia histórica, benchmarks y tablero

**Estado:** Completado y verificado localmente

## Entregables

- Sink Kafka con archivado idempotente en DuckDB y Parquet particionado por
  fecha y bucket.
- Benchmark end-to-end con IDs y cuentas aisladas por ejecución, eventos
  ordenados por tiempo de evento, ground truth y lectura de decisiones
  concurrente con la publicación.
- Dashboard Streamlit para scores, decisiones, alertas recientes y detalle de
  transacciones bloqueadas.
- Prometheus recolecta métricas del worker y el sink; Grafana aprovisiona un
  dashboard operativo.

## Ejecución local

Inicia cada proceso en una terminal distinta:

```powershell
docker compose up -d
python -m src.streaming.processor --metrics-port 8000
python -m src.storage.sink --metrics-port 8001
python -m src.benchmark.run --count 2000 --fraud-rate 0.02 --seed 2026
python -m streamlit run src/dashboard/app.py
```

Grafana queda en `http://localhost:3000` y Prometheus en
`http://localhost:9090`. El dashboard analítico de Streamlit usa los Parquet
archivados.

## Evidencia del benchmark

Última ejecución local con `count=2000`, tasa de escenarios `0.02` y semilla
`2026` (ver `data/benchmarks/latest.json`):

| Métrica | Resultado |
| --- | ---: |
| Eventos publicados | 2.127 |
| Eventos de fraude etiquetados | 26 |
| Falsos positivos | 10 / 2.101 normales (0,476 %) |
| Falsos negativos | 0 / 26 fraudes (0 %) |
| Throughput | 78,04 eventos/s |
| Latencia p50 / p95 / p99 | 9.412 / 18.757 / 19.592 ms |

La corrida confirma la clasificación y la medición end-to-end en el entorno
local. La latencia corresponde a una publicación por lotes que genera cola;
no representa un SLO de producción. Las métricas varían con la máquina y la
carga.

El sink archivó los 2.127 eventos del benchmark; DuckDB/Parquet y el cargador
de datos del dashboard se verificaron localmente. El endpoint de salud de
Streamlit y las APIs de Grafana/Prometheus respondieron correctamente.
