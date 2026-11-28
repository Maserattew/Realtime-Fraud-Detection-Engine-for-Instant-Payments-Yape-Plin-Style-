# Fase 3 — Hito 3: Motor de reglas, scoring y decisión

**Estado:** Completado y probado localmente

## Entregables

- `FraudScorer` evalúa velocidad/pitufeo, viaje imposible con Haversine,
  anomalía de importe mediante MAD/z-score robusto, dispositivo nuevo, fan-in y
  drenaje de cuenta mula, y rebote en el grafo.
- Pesos y límites `APPROVE`/`CHALLENGE`/`BLOCK` son configurables en
  `config/scoring_thresholds.yaml`.
- Cada `FraudDecision` conserva `risk_score` y `reason_codes`; el worker publica
  el sobre de decisión en `transactions.decisions`.
- El simulador separa las identidades de cada escenario de las cuentas del
  tráfico normal. La etiqueta de fraude se asigna al evento que vuelve
  detectable el patrón; los eventos previos son contexto, no falsos negativos.

## Calibración aplicada

- Pitufeo: al menos 10 transferencias pequeñas a 10 destinatarios distintos en
  60 segundos.
- Mula: fan-in P2P desde 6 remitentes distintos en 5 minutos; el drenaje exige
  retirar al menos el 80% del importe recibido.
- Anomalía de importe: mínimo 8 observaciones, z-score modificado de 5 o
  importe de respaldo de S/ 1.500.
- Los patrones sintéticos usan cuentas aisladas para no contaminar las
  etiquetas normales con el estado de una secuencia fraudulenta.

## Verificación

- Pruebas focalizadas cubren las señales y verifican que cada escenario
  sintético coincida con su ground truth accionable.
- La suite completa del repositorio pasa con Redis local.
- En el benchmark end-to-end más reciente, 26 de 26 transacciones etiquetadas
  como fraude recibieron una decisión distinta de `APPROVE`.

Los umbrales están calibrados para el simulador local; deben recalibrarse con
datos representativos antes de usarse como política de producción.
