# Fase 1 — Hito 1: Entorno base y simulador de tráfico

**Estado:** Completada y verificada localmente  
**Meta del hito:** contar con Redpanda y Redis ejecutables localmente, contratos
canónicos y un productor sintético configurable capaz de publicar tráfico
normal y escenarios de fraude trazables en `transactions.raw`.

## Alcance oficial

- Levantar Redpanda y Redis con Docker Compose.
- Definir `TransactionEvent` y `FraudDecision`.
- Generar población sintética documentada: usuarios, comercios, ubicación,
  dispositivo y relaciones frecuentes, con perfiles configurables para pagos
  P2P/QR, comercios de proximidad e interbancarios/agentes.
- Modelar horas punta y quincenas, con montos según perfil.
- Inyectar y etiquetar los cinco patrones descritos en la especificación:
  cuenta mula, pitufeo, toma de cuenta, viaje imposible y rebotes en grafo.
- Permitir perturbaciones de duplicados y eventos fuera de orden.
- Publicar transacciones canónicas al tópico `transactions.raw`; mantener la
  etiqueta de simulación separada del evento de negocio.
- Permitir controlar semilla, volumen, tasa de fraude y perfiles desde CLI/config.
- Criterio del hito: enviar cientos de eventos por segundo sin pérdida.

## Implementación de esta fase

- Contratos Pydantic en `src/schemas/`, incluyendo moneda y tipos del contrato.
- Generador reproducible en `src/simulator/` con perfiles y ground truth separado.
- Productor Kafka compatible con Redpanda y configuración local en
  `docker-compose.yml`.
- Pruebas unitarias de validación, reproducibilidad y escenarios del simulador.

## Ejecución local

```powershell
docker compose up -d
python -m src.simulator.producer --count 1000 --seed 42
```

La etiqueta de ground truth se publica por separado en
`transactions.ground_truth`; el evento de negocio enviado a `transactions.raw`
no incluye etiquetas del simulador. Los duplicados conservan el mismo `tx_id`,
y las perturbaciones de orden cambian el orden de entrega, no el contrato.

## Validación del hito

- [x] `docker compose up -d` inicia Redpanda y Redis; ambos healthy, Redis respondió `PONG` y Redpanda reportó cluster healthy.
- [x] Las pruebas cubren contratos, reproducibilidad y los cinco escenarios.
- [x] El productor envió 1.000 transacciones y se consumieron las 1.000 en `transactions.raw`; throughput medido: 1.366 eventos/segundo.
- [x] Se consumieron las 1.000 etiquetas correspondientes en `transactions.ground_truth`.
- [x] Los errores de publicación se propagan; no se reporta éxito si hay pérdida.

Verificado localmente en Docker Desktop el 27 de noviembre de 2026.
