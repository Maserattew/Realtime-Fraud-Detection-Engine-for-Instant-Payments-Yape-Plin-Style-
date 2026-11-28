# Fase 3 — Hito 3: Motor de reglas, scoring y decisión

**Estado:** Pendiente

## Meta

Evaluar cada transacción con señales deterministas/estadísticas y emitir una
decisión explicable con puntaje entre 0 y 100.

## Trabajo previsto

- Implementar detección de velocidad/pitufeo, viaje imposible con Haversine,
  monto atípico con MAD o z-score robusto, dispositivo nuevo y patrones de
  cuenta mula/rebote en grafo.
- Combinar señales con pesos configurables.
- Aplicar umbrales configurables para `APPROVE`, `CHALLENGE` y `BLOCK`.
- Incluir `reason_codes` en `FraudDecision` y publicar en
  `transactions.decisions`.

## Criterios de aceptación

- Las señales y el cálculo de score tienen pruebas unitarias enfocadas.
- Los escenarios de fraude del simulador producen score alto consistentemente.
- Las transacciones normales son aprobadas mayoritariamente.
- La decisión publicada es válida según el contrato y explica sus señales.
