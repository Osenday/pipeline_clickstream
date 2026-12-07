# Pipeline Clickstream & E-commerce

Pipeline de ingeniería de datos *end-to-end* sobre el comportamiento real de navegación de una tienda en línea multicategoría (REES46, noviembre de 2019). Combina una carga **batch** (histórico en Parquet) con un flujo **streaming** (Kafka), y consolida la información en un modelo estrella que responde cuatro preguntas de negocio en un tablero de Metabase.

- Diseño y decisiones: [references/rfc.md](references/rfc.md)

## Inicio rápido

Requisitos: Docker (con Compose v2), git y [uv](https://docs.astral.sh/uv/).

```bash
git clone <repo> && cd pipeline_clickstream
uv sync                      # entorno local (pruebas y CLI desde el host)
docker compose up -d --build # levanta TODO: Kafka, PostgreSQL, Metabase, pipeline, producer y consumer
```

Tras unos minutos (descarga del Parquet de ~198 MB y primera carga de ~3.6 M filas):

- Tablero: <http://localhost:3000> → usuario `gerente@clickstream.local`, contraseña `Clickstream-2026!`
- Estado del pipeline: `uv run pipeline-clickstream status`
- Pruebas: `uv run pytest -q` y `uv run pipeline-clickstream test`

## Ejecución desde cero (pasos 1 a 11)

Recorrido completo, en el orden de la demostración. Los comandos funcionan igual en PowerShell y en Git Bash y se ejecutan desde la raíz del repositorio. La explicación detallada de cada paso está en la [guía de operación](references/guia.md) (§4 y §5).

**Antes de empezar:** si ya habías ejecutado el proyecto, borra los datos anteriores para partir de cero. Se eliminan contenedores y volúmenes y se vacían `data/` y `logs/`, conservando los `.gitkeep`:

```powershell
# PowerShell
docker compose down -v
Get-ChildItem data, logs -Force | Where-Object Name -ne '.gitkeep' | Remove-Item -Recurse -Force
```

```bash
# Git Bash
docker compose down -v
find data logs -mindepth 1 ! -name '.gitkeep' -delete
```

### Paso 1 — Levantar todo

**Objetivo:** evaluación de la ejecución de punta a punta desde un clon con `docker compose up` y uv.

```bash
uv sync                        # entorno local para la CLI y pytest (solo la primera vez)
docker compose up -d --build   # construye la imagen y levanta los 8 servicios
docker compose ps              # estado de los servicios
```

**Resultado esperado:** `postgres`, `kafka` y `metabase` en `Up (healthy)`; `pipeline`, `producer` y `consumer` en `Up`. `kafka-init` y `metabase-setup` corren una vez y terminan.

### Paso 2 — Seguir la carga inicial

**Objetivo:** evaluación de la ingesta *batch* (Parquet → *landing* → bronze → silver → gold) y del registro de cada paso.

```bash
docker compose logs -f pipeline   # Ctrl+C deja de mostrar el log; el servicio sigue corriendo
```

**Resultado esperado:** en unos 7 minutos, `extract_batch … escritas=3670000`, `load_bronze … leidas=3670000`, los pasos de silver y gold y las 11 pruebas. Termina con `paso=RESUMEN | fin | estado=OK_CON_ADVERTENCIAS`; la advertencia solo es esperada en esta primera corrida.

### Paso 3 — Ver el streaming

**Objetivo:** evaluación de la ingesta en tiempo real (API `/rows` → Kafka → *landing*).

```bash
docker compose logs -f producer consumer   # Ctrl+C para salir; los servicios siguen corriendo
```

**Resultado esperado:** del `producer`, líneas `evento=avance … confirmados=…`; del `consumer`, líneas `evento=flush motivo=mensajes mensajes=1000 rangos=p0:…,p1:…,p2:…`.

### Paso 4 — Capas separadas

**Objetivo:** evaluación de las capas bronze, silver y gold en esquemas separados.

```bash
docker compose exec postgres psql -U pipeline -d clickstream -c "\dn"
uv run pipeline-clickstream status
```

**Resultado esperado:** los esquemas `bronze`, `silver`, `gold` y `meta`, y las últimas corridas, *checkpoints* y filas por capa.

### Paso 5 — Orden de las transformaciones

**Objetivo:** evaluación de las transformaciones en archivos versionados, uno por tabla, ejecutados en orden de sus dependencias.

```bash
uv run pipeline-clickstream orden
```

**Resultado esperado:** la lista por capa con `archivo -> tabla  depende de: …`. `12_dim_usuario` aparece antes que `11_dim_producto` porque el orden lo deciden las dependencias, no el nombre del archivo.

### Paso 6 — Carga incremental e idempotente

**Objetivo:** evaluación de la carga incremental e idempotente con *checkpoint*: una segunda corrida deja gold igual.

```bash
docker compose stop producer consumer pipeline   # gold deja de recibir datos nuevos
uv run pipeline-clickstream run                  # absorbe lo pendiente; anota huella_gold
uv run pipeline-clickstream run                  # leidas=0 y la MISMA huella_gold
uv run pipeline-clickstream huella               # huella global y por tabla
uv run pipeline-clickstream run --reprocess      # opcional (~4 min): reprocesa todo bronze, misma huella
```

**Resultado esperado:** en la línea `RESUMEN` de la segunda corrida, `leidas=0 escritas=0` y la misma `huella_gold` que en la primera. Con `--reprocess`, de nuevo la misma huella.

### Paso 7 — Filas malas

**Objetivo:** evaluación de las pruebas que buscan filas malas: se inyectan 8 filas defectuosas, una por motivo de rechazo, y se comprueba que todas se rechazan sin tocar gold.

```bash
uv run pipeline-clickstream inject-bad
uv run pipeline-clickstream run
docker compose exec postgres psql -U pipeline -d clickstream -c "SELECT motivo, count(*) FROM silver.eventos_rechazados GROUP BY 1 ORDER BY 1;"
uv run pipeline-clickstream test     # las 11 pruebas SQL, sin cargar datos
uv run pytest -q                     # 38 pruebas de código
```

**Resultado esperado:** `silver.eventos_rechazados … escritas=8`, los 8 motivos en la tabla y la misma `huella_gold` que en el paso 6. Las pruebas bloqueantes salen `OK`; en esa corrida `t10` da `ADVERTENCIA`, lo cual es esperado. `pytest` termina con `38 passed`.

### Paso 8 — Manejo de fallos

**Objetivo:** evaluación del manejo de fallos y su justificación: se mata el *consumer* a mitad del flujo y se comprueba que no se pierde ningún evento.

```bash
docker compose start producer consumer pipeline   # reanuda el streaming; espera 1 min
docker compose kill consumer                      # caída abrupta, sin cierre ordenado
docker compose start consumer                     # retoma desde su último offset confirmado
docker compose logs --tail 5 consumer             # repetir tras ~1 min
```

**Resultado esperado:** `evento=inicio` sin un `evento=cierre` antes, que indica la caída abrupta. Los siguientes `flush` continúan justo en el *offset* siguiente al último confirmado (por ejemplo, `p0:…-73164` → `p0:73165-…`): no hay huecos ni duplicados.

### Paso 9 — Registro de corridas

**Objetivo:** evaluación del registro con hora y filas leídas, escritas y rechazadas por paso.

```bash
docker compose exec postgres psql -U pipeline -d clickstream -c "SELECT inicio, paso, estado, filas_leidas, filas_escritas, filas_rechazadas, duracion_s FROM meta.run_log ORDER BY id DESC LIMIT 20;"
```

**Resultado esperado:** una fila por paso de las últimas corridas, con hora, estado, conteos y duración; cada corrida cierra con una fila `RESUMEN`. Lo mismo queda en `logs/pipeline.log`.

### Paso 10 — Tablero

**Objetivo:** evaluación del tablero para la gerencia: las 4 preguntas de negocio y la salud del pipeline.

Abrir <http://localhost:3000/dashboard/2#refresh=60> con el usuario `gerente@clickstream.local` y la contraseña `Clickstream-2026!`. Si el id no es `2`, el tablero aparece en el menú lateral como **Clickstream — Gerencia**.

**Resultado esperado:** P1 (top 5 del día), P3 (horas pico), P2 (embudo por categoría con alerta de abandono), P4 (precio comprado vs. abandonado), Salud del pipeline, Registro de corridas y Pruebas de filas malas.

### Paso 11 — Apagar

**Objetivo:** detener los servicios conservando los datos.

```bash
docker compose stop   # conserva los datos; se retoma con docker compose start
```

Para volver a empezar de cero, repite los comandos de **Antes de empezar**.

## Fuentes de datos

| Fuente | Tipo | Formato | Descripción |
|---|---|---|---|
| Hugging Face `kevykibbz/ecommerce-behavior-data-from-multi-category-store_oct-nov_2019` — archivo Parquet | Batch | Parquet | Histórico inicial (~3.67 M eventos de noviembre 2019). |
| Hugging Face Datasets Server `/rows` | Streaming | JSON | Un *producer* lee las filas siguientes de la API y las publica en el *topic* `eventos_navegacion` de Kafka; un *consumer* las escribe en landing como JSONL. |

Sin credenciales: ambas fuentes son públicas.

## Flujo

```
HF Parquet ──(extract-batch)──────────────┐
                                           ├─> data/landing ─> bronze ─> silver ─> gold ─> Metabase
HF /rows ─(producer)─> Kafka ─(consumer)──┘        (crudo)    (texto)   (tipado,   (estrella,
                                                                          rechazos)  vistas P1–P4)
```

Cada `LOOP_SECONDS` (300 s) el servicio `pipeline` carga solo lo nuevo (checkpoints), corre 11 pruebas de filas malas y registra la corrida en `meta.run_log`.

## Preguntas de negocio

1. ¿Cuáles son los 5 productos más vistos del día y a qué categoría pertenecen?
2. ¿Qué categorías tienen muchas vistas pero baja tasa de carrito o compra?
3. ¿Cuáles son las horas pico de interacción?
4. ¿Cuál es el precio promedio de lo comprado frente a lo visto y abandonado?

## Estructura

```
docker/            Dockerfile de la aplicación
docker-compose.yml Orquestación completa
metabase/          Definición del tablero (tarjetas y layout)
sql/ddl/           Esquemas bronze, silver, gold, meta
sql/silver/        Una transformación por tabla (cabeceras table/depends_on/checkpoint)
sql/gold/          Dimensiones, hechos y vistas de negocio
sql/tests/         Pruebas de filas malas (t01–t11)
src/pipeline_clickstream/  CLI `pipeline-clickstream` (extracción, carga, runner, calidad, producer, consumer)
tests/             Pruebas unitarias y de reglas (pytest)
data/, logs/       Landing y bitácoras (montados desde los contenedores; no se versionan)
references/        RFC, plan y guía
```
