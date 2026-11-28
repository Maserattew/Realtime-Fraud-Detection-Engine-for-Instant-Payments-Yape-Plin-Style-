# Guía general del motor de detección de fraude

## 1. ¿Qué construye este proyecto?

Este proyecto implementa una versión local y demostrativa de un motor que
analiza pagos instantáneos y decide si cada transacción parece normal o requiere
atención. Está inspirado en pagos P2P, QR y comercios de proximidad del Perú,
pero trabaja con datos sintéticos: no se conecta a Yape, Plin ni a sistemas
bancarios reales.

Por cada transacción, el sistema calcula un puntaje de riesgo de 0 a 100 y
produce una de estas decisiones:

- `APPROVE`: la operación puede continuar.
- `CHALLENGE`: se necesita una verificación adicional.
- `BLOCK`: la operación se considera suficientemente riesgosa para bloquearla.

La decisión incluye `reason_codes`, que explican qué señales contribuyeron al
resultado. El objetivo es mostrar cómo se combinan mensajería, estado temporal,
reglas explicables, persistencia y observabilidad en un flujo de datos.

## 2. El recorrido de una transacción

El camino principal se puede leer de izquierda a derecha:

```text
Simulador
   │ transacción sintética
   ▼
Redpanda: transactions.raw
   │
   ▼
Worker de streaming ───── Redis
   │                    estado y ventanas
   │ decisión
   ▼
Redpanda: transactions.decisions
   ├── Sink ── DuckDB y Parquet ── Streamlit
   └── Métricas ── Prometheus ── Grafana
```

En palabras sencillas:

1. **El simulador genera operaciones.** Puede producir actividad normal y
   escenarios de fraude reproducibles mediante una semilla.
2. **Redpanda recibe los eventos.** Usa el protocolo compatible con Kafka para
   desacoplar al productor del procesador.
3. **El worker evalúa cada evento.** Valida el contrato, consulta el contexto
   reciente en Redis, aplica las reglas y publica una decisión.
4. **Redis conserva el estado operativo.** Permite consultar rápidamente la
   actividad reciente de las cuentas sin recorrer todo el histórico.
5. **El sink archiva los resultados.** Consume decisiones y las guarda en
   DuckDB y archivos Parquet para análisis posteriores.
6. **Los tableros muestran distintas perspectivas.** Grafana presenta métricas
   operativas; Streamlit permite explorar decisiones y transacciones archivadas.

## 3. ¿Cómo entiende el motor el contexto?

Una transacción individual puede parecer normal, aunque su secuencia no lo sea.
Por eso el worker considera operaciones anteriores del remitente y del
destinatario. Redis mantiene perfiles y ventanas de 60 segundos, 5 minutos,
1 hora y 24 horas.

Las ventanas usan el **tiempo del evento** (`timestamp_utc`), es decir, cuándo
ocurrió la operación, y no solamente cuándo llegó al procesador. Esto importa
cuando hay retrasos o mensajes fuera de orden. El sistema también:

- deduplica usando `tx_id`, para que un reintento no aplique dos veces el mismo
  cambio de estado;
- permite una tardanza controlada de hasta cinco minutos respecto al watermark
  por cuenta;
- dirige los eventos inválidos o demasiado tardíos a `transactions.errors`;
- aplica la deduplicación y la actualización de estado con lógica atómica en
  Redis.

El estado de Redis es temporal y operacional. No reemplaza el almacenamiento
histórico de DuckDB y Parquet.

## 4. ¿Qué señales de fraude busca?

El motor combina reglas deterministas y estadísticas configurables en
`config/scoring_thresholds.yaml`. Entre las señales implementadas están:

- **Velocidad y pitufeo:** muchas transferencias pequeñas en una ventana breve
  y hacia distintos destinatarios.
- **Viaje imposible:** compara ubicaciones consecutivas y el tiempo entre ellas
  mediante distancia geográfica (Haversine) y velocidad estimada.
- **Importe atípico:** compara una operación con el historial del usuario usando
  estadística robusta, como mediana y z-score modificado.
- **Dispositivo nuevo:** detecta cambios respecto al dispositivo habitual.
- **Cuenta mula:** observa concentraciones de depósitos (`fan-in`) y un posible
  drenaje rápido de los fondos recibidos.
- **Rebote en el grafo:** busca transferencias que avanzan rápidamente entre
  cuentas.

Las señales aportan riesgo y códigos explicativos. Los umbrales permiten
decidir cuándo aprobar, pedir un desafío o bloquear. No es un modelo de
aprendizaje automático: son reglas explicables ajustadas para los escenarios
sintéticos del proyecto.

## 5. ¿Cómo se generan y etiquetan los datos?

El simulador crea perfiles de actividad y puede introducir cinco patrones:
cuenta mula, pitufeo, toma de cuenta, viaje imposible y rebotes en grafo. También
puede producir duplicados y alterar el orden de entrega para probar el
procesamiento.

El flujo separa las etiquetas de referencia (*ground truth*) del evento normal:

- `transactions.raw` contiene transacciones de negocio sin la etiqueta de
  fraude.
- `transactions.ground_truth` conserva las etiquetas de prueba para evaluar el
  benchmark.

Los escenarios usan cuentas diferenciadas y la etiqueta de fraude se asigna al
evento en el que el patrón ya puede detectarse. Así se evita contar como
“fraude no detectado” una operación que solo aporta contexto y todavía no da
indicios suficientes.

## 6. ¿Para qué sirve cada tecnología?

| Tecnología | Función en el proyecto |
| --- | --- |
| Python | Simulador, contratos, worker, reglas, sink, benchmark y Streamlit. |
| Redpanda | Transporte de eventos compatible con Kafka. |
| Redis | Deduplicación, perfiles y ventanas temporales de baja latencia. |
| DuckDB | Consultas analíticas locales sobre los datos archivados. |
| Parquet | Formato columnar para guardar el histórico de forma eficiente. |
| Prometheus | Recolección de métricas del worker y el sink. |
| Grafana | Visualización de métricas operativas. |
| Streamlit | Exploración analítica de decisiones y transacciones archivadas. |
| Docker Compose | Inicio local de Redpanda, Redis, Prometheus y Grafana. |
| pytest y Ruff | Pruebas automatizadas y comprobaciones de calidad de Python. |

Docker Compose inicia los servicios de infraestructura. El worker, el sink y
Streamlit se ejecutan como procesos Python aparte; por eso se inician en
terminales adicionales.

### Por qué Streamlit y Grafana muestran datos diferentes

Los dos tableros complementan sus funciones; no consultan la misma fuente ni
responden la misma pregunta:

| | Streamlit | Grafana |
| --- | --- | --- |
| **Para qué sirve** | Analizar decisiones y alertas guardadas. | Vigilar el comportamiento operativo del flujo. |
| **Fuente** | DuckDB y archivos Parquet que produjo el sink. | Métricas que Prometheus recoge de los procesos. |
| **Qué muestra** | Cantidad de decisiones archivadas, bloqueos, desafíos, score medio, distribución histórica y alertas con detalle. | Transacciones por segundo, latencias p95/p99 del procesador, tasa de decisiones y distribución reciente de scores. |
| **Periodo** | La aplicación carga todas las particiones Parquet disponibles; no aplica un selector de periodo. | El dashboard inicia en los últimos 15 minutos y se actualiza cada 5 segundos; sus consultas calculan tasas sobre ventanas de 1 o 5 minutos. |
| **Fraude etiquetado** | Puede mostrar `is_fraud` y `fraud_pattern` cuando existe una etiqueta de referencia asociada. | No consulta las etiquetas del simulador ni muestra filas individuales; visualiza métricas agregadas. |

Por eso, por ejemplo, “decisiones archivadas” en Streamlit es un total
histórico, mientras que “decisiones emitidas” en Grafana es una tasa reciente,
no el mismo total. Streamlit depende de que el sink haya escrito los archivos;
Grafana depende de que Prometheus esté recogiendo métricas de los procesos.
Puede haber una demora entre que el worker decide y que el sink archive esa
decisión. También puede haber historial visible en Streamlit aunque el worker
ya no esté ejecutándose, o métricas recientes en Grafana antes de que los
archivos se hayan actualizado.

Las latencias tampoco son directamente comparables: Grafana mide el tiempo que
el worker dedica a procesar una transacción; el benchmark mide desde que publica
el evento hasta que recibe la decisión, incluyendo la espera en el flujo. Para
comparar actividad, ejecuta worker y sink, publica una corrida nueva, espera a
que se archive y selecciona en Grafana un periodo que incluya esa corrida.

## 7. Los cuatro hitos completados

### Hito 1: entorno base y simulador

Se preparó el entorno local con Redpanda y Redis, se definieron los contratos
canónicos y se implementó el productor sintético. Se verificó la publicación de
1.000 transacciones y sus etiquetas; en esa prueba el productor alcanzó
1.366 eventos por segundo.

### Hito 2: estado y ventanas deslizantes

Se implementó el worker Kafka en Python y la integración con Redis. Se añadieron
deduplicación, ventanas basadas en tiempo de evento, tolerancia a eventos
tardíos y una ruta de errores. La prueba local de `apply_event` con lectura de
ventanas midió p50 de 2,257 ms y p95 de 2,890 ms en una muestra de 100 eventos.

### Hito 3: reglas, scoring y decisión

Se incorporaron las señales de riesgo, los umbrales configurables y las
decisiones `APPROVE`, `CHALLENGE` y `BLOCK`, acompañadas de `reason_codes`.
También se ajustaron los escenarios sintéticos para aislar sus cuentas y
comparar las decisiones contra etiquetas accionables.

### Hito 4: persistencia, benchmark y tableros

Se añadió el archivado idempotente en DuckDB y Parquet, un benchmark de extremo
a extremo, el dashboard de Streamlit y métricas para Prometheus/Grafana. Se
verificó localmente que el sink archivara los eventos del benchmark y que ambos
tableros cargaran.

## 8. Resultados y cómo interpretarlos

En la última corrida documentada (`count=2000`, tasa de escenarios `0.02`,
semilla `2026`) se obtuvieron estos resultados:

| Medición | Resultado |
| --- | ---: |
| Eventos publicados | 2.127 |
| Fraudes etiquetados | 26 |
| Falsos positivos | 10 de 2.101 normales (0,476 %) |
| Falsos negativos | 0 de 26 fraudes (0 %) |
| Throughput del benchmark | 78,04 eventos/s |
| Latencia p50 / p95 / p99 | 9 412 / 18 757 / 19 592 ms (aprox. 9,41 / 18,76 / 19,59 s) |

Estas cifras corresponden a una corrida local y reproducible, no a una garantía
de producción. En particular, el benchmark publica por lotes y puede crear una
cola; su latencia no debe interpretarse como un SLO de producción. Los
resultados cambian según el equipo y la carga. Los umbrales se calibraron con el
simulador y necesitarían datos representativos y validación adicional antes de
usarse en un sistema financiero real.

## 9. Cómo iniciar el entorno local

Desde la raíz del repositorio, inicia Docker Compose:

```powershell
docker compose up -d
```

Después, abre terminales separadas para los procesos de aplicación:

```powershell
python -m src.streaming.processor --metrics-port 8000
```

```powershell
python -m src.storage.sink --metrics-port 8001
```

Con el worker y el sink activos, puedes ejecutar el benchmark:

```powershell
python -m src.benchmark.run --count 2000 --fraud-rate 0.02 --seed 2026
```

Para abrir el dashboard analítico:

```powershell
python -m streamlit run src/dashboard/app.py
```

Direcciones locales:

- Streamlit: <http://localhost:8501>
- Dashboard del proyecto en Grafana:
  <http://localhost:3000/d/fraud-engine/fraud-detection-engine>
- Prometheus: <http://localhost:9090>

Streamlit no requiere login en esta configuración. Grafana usa las credenciales
del entorno local; no guardes contraseñas locales en este documento ni en Git.

## 10. Cómo recorrer el repositorio

- [`README.md`](../README.md): resumen, arquitectura y mapa del repositorio.
- [`docs/architecture.md`](./architecture.md): responsabilidades y flujo de los
  componentes.
- [`docs/phases/`](./phases/): entregables y verificación de cada hito.
- [`src/simulator/`](../src/simulator/): generación y publicación de eventos.
- [`src/streaming/`](../src/streaming/): consumo, estado y decisiones.
- [`src/state/`](../src/state/): ventanas y estado en Redis.
- [`src/scoring/`](../src/scoring/): señales y puntaje de riesgo.
- [`src/storage/`](../src/storage/): archivado y persistencia analítica.
- [`src/benchmark/`](../src/benchmark/): mediciones de clasificación y
  rendimiento.
- [`src/dashboard/`](../src/dashboard/): aplicación Streamlit.
- [`config/`](../config/): perfiles y umbrales configurables.
- [`tests/`](../tests/): pruebas automatizadas.

## 11. Límites del proyecto

Este repositorio es una demostración técnica local. No integra APIs bancarias o
billeteras reales, no usa datos privados y no debe tratarse como una política
lista para producción. La ingesta real es una posibilidad de extensión mediante
el contrato canónico, no una integración ya desplegada. Antes de una aplicación
real habría que validar seguridad, operación, capacidad, umbrales y desempeño
con datos autorizados y representativos.
