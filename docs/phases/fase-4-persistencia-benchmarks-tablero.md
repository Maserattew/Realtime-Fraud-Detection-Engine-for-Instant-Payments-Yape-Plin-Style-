# Fase 4 — Hito 4: Persistencia histórica, benchmarks y tablero

**Estado:** Pendiente

## Meta

Persistir eventos y decisiones para auditoría, medir el rendimiento end-to-end
y visualizar alertas y métricas en un entorno reproducible.

## Trabajo previsto

- Consumir `transactions.decisions` y guardar transacciones/alertas en Parquet,
  consultables con DuckDB y particionados por fecha.
- Medir latencia end-to-end p50/p95/p99, throughput sostenido y falsos
  positivos/negativos en escenarios con ground truth.
- Crear tablero local: Grafana para métricas y alertas operativas, y una vista
  Streamlit para alertas recientes, puntajes y transacciones bloqueadas.
- Documentar la ejecución local de extremo a extremo.

## Criterios de aceptación

- Histórico consultable en Parquet/DuckDB con esquema documentado.
- Benchmarks reproducibles reportan latencias, throughput y errores de
  clasificación respecto al ground truth.
- El tablero muestra alertas recientes y detalles explicables de decisiones.
- La ejecución del sistema completo está documentada y es reproducible.
