# RFC — Pipeline Clickstream & E-commerce

| Campo | Valor |
|---|---|
| **Integrantes** | Oscar Senday (individual) |
| **Estado** | v2.1 — implementado (fases 1–7); valores medidos en §1 y §7 |
| **Última actualización** | 06/12/2026 |
| **Guía de operación** | [guia.md](guia.md) |
| **Stakeholder** | Gerente de E-commerce |
| **Repositorio** | [github.com/Osenday/pipeline_clickstream](https://github.com/Osenday/pipeline_clickstream) |
| **Propuesta original (Tarea 5)** | [documentacion.md](documentacion.md) |
| **Plan detallado de construcción** | [detailed_plan.md](detailed_plan.md) |
| **Fuente de datos** | [REES46 en Hugging Face](https://huggingface.co/datasets/kevykibbz/ecommerce-behavior-data-from-multi-category-store_oct-nov_2019) · [API Dataset Viewer `/rows`](https://huggingface.co/docs/dataset-viewer/rows) · [Origen en Kaggle (REES46 / Open CDP)](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) |
| **Fuente anterior (descartada)** | [FakeStoreAPI — documentación](https://fakestoreapi.com/docs) · [Notebook 0](../notebooks/0_test-fakestoreapi.ipynb) |
| **Criterios de evaluación** | [Criterios.pdf](Criterios.pdf) |

## Registro de cambios respecto a la v1 (19/11/2026)

| Sección | Qué cambió | Por qué |
|---|---|---|
| Fuentes (§3.2, §5.1) | FakeStoreAPI + simulador `Faker` → **REES46 eCommerce Behavior Data** (Hugging Face): lote histórico en Parquet + *replay* de `/rows` por Kafka | FakeStoreAPI tiene 20 productos y 4 categorías, y los eventos eran 100 % inventados, así que las respuestas del tablero reflejarían las probabilidades del simulador y no el comportamiento de usuarios (ver §3.2). Dunnhumby se evaluó y se descartó (§3.2). |
| Objetivos (§1) | Redactados como resultados verificables y ligados a los criterios de §7 | Comentario del revisor #3 |
| Encabezado | Enlaces a la propuesta, al repo, a la fuente y al plan | Comentario del revisor #1 |
| Almacén (§5.3) | Esquemas `dw`/`mart` → **`bronze`, `silver`, `gold`** (+ `meta`) | Criterio de evaluación «almacén en capas» |
| Transformación (§5.4) | `transform.py` (`pandas`) → **un archivo `.sql` por tabla** ejecutado en orden de dependencias por un *runner* Python | Criterio «uno por tabla, en orden de sus dependencias». `pandas` queda para leer el Parquet y para el notebook de validación. |
| Doble clic (§5.4.5) | Índice `UNIQUE` en (`user_session`, `product_id`, `event_type`, `event_time`) en silver | Comentarios #27 y #28: detectar el doble clic aunque caiga en micro-lotes distintos, conservando el id propio de cada clic |
| *Consumer* (§5.4.3) | Ya no se promete el mismo nombre de archivo tras un reinicio; se aceptan traslapes y se deduplica por `row_idx` | Comentario #25 |
| Frescura (§5.6, §7) | Un solo umbral: **6 min** en la prueba y en el criterio de éxito | Comentario #31 |
| Fechas | Se conservan las originales (nov. 2019, UTC); «hoy» = último día cargado | Los datos son históricos; desplazarlos alteraría el dato original |
| Implementación (06/12/2026, v2.1) | Reglas de rechazo como función `silver.f_bronze_validado` en lugar de vista; motivo `formato_invalido`; P4 materializada; *flush* por inactividad (15 s); Metabase provisionado por API; `.env` opcional; DDL aplicado por `init` | Rendimiento medido con el volumen real y reproducibilidad sin pasos manuales; detalle en [detailed_plan.md](detailed_plan.md#estado-de-implementación-06122026) |
| Consideraciones (§8) | Sección nueva: reproducibilidad, limitaciones, riesgos, preguntas al revisor y plan con responsable único | Comentario #43 |

---

## 1. Objetivos

**Objetivo general:** construir un *pipeline* de datos de punta a punta, reproducible desde un clon del repositorio, que integre por lote y en flujo continuo los eventos de navegación reales de una tienda en línea multicategoría (vistas, carritos y compras) en un modelo analítico por capas. El fin es que el Gerente de E-commerce identifique qué se mira, qué se abandona y cuándo hay más tráfico, y decida con eso presupuesto, precios e infraestructura.

**Objetivos específicos** (cada uno se verifica con un criterio de §7; la columna «Estado» se llena para la presentación):

| # | Objetivo verificable el día de la entrega | Criterio (§7) | Parte del sistema que lo resuelve | Estado |
|---|---|---|---|---|
| 1 | El tablero responde las **4 preguntas de negocio** (§5.2) con datos de REES46, y cada cifra coincide con un cálculo independiente en `pandas`. | 10 | `gold.v_p1…v_p4` + Metabase + `notebooks/1_validacion_rees46.ipynb` | **Cumplido:** 9/9 tarjetas con datos; pandas vs. gold con diferencia 0 en P1, P2, P3 y total |
| 2 | El sistema ingiere **por dos vías**: un lote histórico en Parquet (~3.6 M eventos) y un flujo continuo de `/rows` → Kafka que avanza desde su punto de control. | 2 | `extract_batch.py`, `producer.py`, `consumer.py` | **Cumplido:** 3,670,000 filas por lote + flujo continuo desde `row_idx` 3,670,000 |
| 3 | **Ningún evento publicado se pierde:** diferencia 0 entre los `row_idx` confirmados por el *producer* y los `row_idx` únicos en *landing*, incluso matando el *consumer* a mitad del flujo. | 3 | `producer.py` (`acks=all`) + `consumer.py` (*commit* después de escribir) | **Cumplido:** 30,500 confirmados = 30,500 únicos, con `kill` del *consumer* |
| 4 | *Landing* conserva cada archivo y mensaje **sin modificar**: bronze se puede reconstruir desde cero solo con `data/landing/`. | 4 | `data/landing/` + `pipeline-clickstream rebuild --si` | **Cumplido:** huella idéntica tras reconstruir |
| 5 | Silver queda **limpio y conciliado**: 0 filas malas en las pruebas bloqueantes, cada rechazo con su motivo y `leídas = escritas + rechazadas` en el 100 % de las corridas. | 5, 6 | `sql/silver/*.sql` + `sql/tests/` | **Cumplido:** 9/9 bloqueantes en 0; t08 concilia cada fila de bronze |
| 6 | Gold es un **modelo estrella** con grano de un evento, y cada vista de negocio responde en ≤ 3 s sobre ≥ 3.6 M hechos. | 7, 9 | `sql/gold/*.sql` | **Cumplido:** vistas ≤ 1 s (P4 materializada) sobre 3.7 M hechos |
| 7 | La carga es **incremental e idempotente**: cada corrida lee solo lo nuevo y guarda su punto de control; una segunda corrida lee 0 filas y deja la huella de gold idéntica. | 5 | `meta.checkpoints`, `meta.archivos_procesados`, `ON CONFLICT` | **Cumplido:** 2.ª corrida `leidas=0`, huella idéntica |
| 8 | El gerente ve en Metabase P1–P4 y la salud del *pipeline*, con una **frescura ≤ 6 min** mientras el flujo está activo. | 8 | Metabase + `gold.v_salud_pipeline` | **Cumplido:** t11 OK en cada ciclo de 5 min (advertencia solo en la carga inicial) |
| 9 | Desde un **clon limpio**, `docker compose up` deja el tablero con datos siguiendo solo el README; cada corrida queda en `meta.run_log` (hora y filas leídas, escritas y rechazadas por paso) y hay ≥ 5 pruebas de filas malas. | 1, 11, 12 | `docker-compose.yml`, `uv.lock`, README, `run_log.py`, `quality.py` | **Cumplido:** `docker compose up -d` desde volúmenes vacíos; 11 pruebas SQL + 38 `pytest` |

## 2. No objetivos

| # | No objetivo | Razón |
|---|---|---|
| 1 | **Procesar el *dataset* completo** (CSV de 14.8 GB, ~110 M eventos, oct.–nov. 2019). | `/rows` solo indexa las primeras 36.6 M filas (1–16 nov. 2019), y eso ya es más de lo que una laptop necesita para responder P1–P4. Un archivo de 14.8 GB no cambia ninguna respuesta y sí pone en riesgo la reproducibilidad. |
| 2 | **Latencia de segundos** (Flink, Spark Streaming, ksqlDB). | Las decisiones del gerente se toman en horas. Un micro-lote cada 5 min da una frescura de ≤ 6 min, suficiente para esas decisiones. |
| 3 | **Desplazar los eventos al tiempo actual.** | Se conserva `event_time` original (2019). «Hoy» en P1 es el último día con datos cargados. Alterar la fecha falsearía el dato. |
| 4 | **Historia de cambios de las dimensiones (SCD tipo 2).** | Ninguna pregunta pide «cómo era antes» el producto o la categoría. El único atributo que cambia con frecuencia (el precio) se guarda en el **hecho**, al momento del evento (§5.3). |
| 5 | ***Exactly-once* de punta a punta con transacciones de Kafka.** | Se usa *at-least-once* + idempotencia por `row_idx`. En gold el efecto es el mismo, con mucha menos complejidad. |
| 6 | **Schema Registry y Avro/Protobuf.** | Un *producer* y un *consumer* del mismo repo. Basta JSON con `schema_version`. |
| 7 | **Orquestador dedicado** (Airflow, Dagster, Prefect). | El flujo es lineal; una CLI con candado y `--loop` lo cubre (§6). |
| 8 | **Nube, alta disponibilidad o varios *brokers*.** | El entregable es local con Docker Compose. |
| 9 | **Integrar Dunnhumby** o mantener FakeStoreAPI. | No comparten llaves con REES46 y no aportan a P1–P4 (§3.2). |
| 10 | **Modelos predictivos** (recomendación, *churn*, pronóstico). | Las 4 preguntas son descriptivas. |
| 11 | **Atribución de marketing** (campañas, canales, UTM). | REES46 no trae canal ni campaña. |
| 12 | **Datos personales.** | `user_id` y `user_session` de REES46 ya vienen anonimizados (enteros y UUID). No hay PII. |

## 3. Contexto (Background)

### 3.1 El problema

- **Quién:** el **Gerente de E-commerce**, responsable del presupuesto de marketing, de precios y promociones, y de pedir capacidad de infraestructura.
- **Qué decisión quiere tomar:**
  1. **Reasignar presupuesto de marketing** hacia los productos que más atención reciben hoy.
  2. **Lanzar promociones o revisar precios** en las categorías que se miran mucho pero se compran poco.
  3. **Dimensionar la infraestructura web** para las horas pico.
  4. **Entender la sensibilidad al precio:** si lo que se compra es sistemáticamente más barato que lo que solo se mira.
- **Por qué hoy no puede:** la navegación (vistas, carritos) y la venta (compras, precio, categoría) no están integradas en un lugar consultable con pocos minutos de retraso. El gerente decide con intuición o con reportes estáticos que llegan tarde.

### 3.2 Problemas encontrados con la fuente original

La v1 del RFC usaba **FakeStoreAPI** como catálogo y un **simulador con `Faker`** como generador de eventos. Al construir y medir esa fuente (notebook 0, 19/11/2026) aparecieron estas limitantes:

| # | Limitante de FakeStoreAPI | Evidencia | Consecuencia para el proyecto |
|---|---|---|---|
| 1 | **Catálogo diminuto y fijo:** 20 productos y 4 categorías. | `GET /products`: 20 productos, 10,640 bytes; `electronics` 6, `women's clothing` 6, `men's clothing` 4, `jewelery` 4. | P1 («top 5») elige 5 de 20; P2 compara solo 4 categorías. Las respuestas son triviales y no hay variedad para encontrar patrones. |
| 2 | **No hay comportamiento de navegación.** La API no tiene vistas, clics ni sesiones. | Los *endpoints* son `/products`, `/carts`, `/users` y `/auth`. | El 100 % de los eventos tendría que inventarse. Las «respuestas» del tablero serían las probabilidades programadas en el simulador, no un hallazgo. |
| 3 | **Las compras de la API no sirven.** | `/carts`: solo 7 carritos, todos de 2020 y sin relación con los eventos simulados. | Las compras también tendrían que simularse; las tasas de conversión no son reales. |
| 4 | **Usuarios insuficientes.** | `GET /users` devuelve 10 usuarios. | Había que fabricar el padrón de usuarios con `Faker`. |
| 5 | **Catálogo estático.** | Mismo contenido en todas las extracciones. | La carga incremental del catálogo nunca tendría algo nuevo que leer: la demo de «leer solo lo nuevo» dependería por completo del simulador. |
| 6 | **Sin historia de precios.** | Un precio único por producto, sin fechas. | P4 (sensibilidad al precio) se reduciría a comparar 20 precios fijos. |
| 7 | **API de prueba sin garantías.** | Servicio gratuito sin SLA; latencia de ~2.7 s en frío. | Riesgo de que no responda el día de la demo. |

**Alternativas evaluadas para reemplazarla:**

| Fuente | Qué trae | Veredicto |
|---|---|---|
| **Dunnhumby «The Complete Journey»** (Kaggle `frtgnn/dunnhumby-the-complete-journey`, zip de 130 MB, descarga sin credenciales) | 2,500 hogares, ~2.6 M líneas de transacción, productos, campañas y cupones | **Descartada:** solo trae compras (no vistas ni carritos), así que no responde P1, P2 ni P4. Tampoco comparte llaves con ninguna fuente de navegación. |
| **REES46 eCommerce Behavior Data** (Hugging Face, API REST pública) | Eventos reales de una tienda multicategoría: `view`, `cart`, `purchase`, con producto, categoría, marca, precio, usuario y sesión | **Elegida:** responde P1–P4 con datos reales, se accede sin credenciales y su `row_idx` funciona como punto de control incremental. |

### 3.3 Referencias

| Referencia | Qué es | Dónde se encuentra | Qué decisión ayuda a tomar o justificar |
|---|---|---|---|
| **Kimball & Ross, *The Data Warehouse Toolkit*, 3.ª ed., cap. 1–3 y 15 «Electronic Commerce»** | Modelado dimensional; el cap. 15 modela *clickstream*. | Wiley, 2013. | Hecho con **grano de evento atómico**, `sesion_id` como **dimensión degenerada** y **precio en el hecho**. |
| **Kimball Group — técnicas de SCD (tipos 0–7)** | Catálogo de técnicas de cambio lento. | <https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/> | **SCD 1** para producto, categoría y usuario; **tipo 0** para tiempo (§5.3). |
| **Reis & Housley, *Fundamentals of Data Engineering*, cap. 7–8** | Ciclo de vida de la ingeniería de datos. | O'Reilly, 2022. | *Landing* inmutable para reprocesar; micro-lotes frente a *streaming* puro; *at-least-once* + idempotencia. |
| **Databricks — *Medallion Architecture*** | Patrón bronze/silver/gold. | <https://www.databricks.com/glossary/medallion-architecture> | Qué va en cada capa: bronze crudo, silver limpio y conformado, gold para el negocio. |
| **Kleppmann, *Designing Data-Intensive Applications*, cap. 11** | *Logs*, *offsets*, semánticas de entrega. | O'Reilly, 2017. | Kafka como *buffer* durable; confirmar *offsets* **después** de persistir. |
| **Apache Kafka — *Message Delivery Semantics*** | *At-most/at-least/exactly-once*, `acks`, idempotencia. | <https://kafka.apache.org/documentation/#semantics> | `acks=all`, `enable.idempotence=true`, `enable.auto.commit=false`. |
| **confluent-kafka-python** | Cliente oficial. | <https://docs.confluent.io/kafka-clients/python/current/overview.html> | *Delivery callback* y `commit(asynchronous=False)`. |
| **Imagen `apache/kafka` (KRaft)** | Kafka sin Zookeeper. | <https://hub.docker.com/r/apache/kafka> | Un contenedor menos. |
| **Hugging Face Dataset Viewer — `/rows`, `/size`, `/parquet`** | API REST de lectura paginada de *datasets*. | <https://huggingface.co/docs/dataset-viewer/rows> | `offset` + `length ≤ 100` como base del *producer* incremental; `/parquet` para el lote histórico. |
| **REES46 / Open CDP — *eCommerce behavior data from multi category store*** | *Dataset* original y descripción de columnas. | <https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store> | Semántica de `event_type`, `category_code` y `user_session`; `event_time` en UTC. |
| **PostgreSQL — `INSERT … ON CONFLICT` y *advisory locks*** | *Upsert* nativo y candados de aplicación. | <https://www.postgresql.org/docs/current/sql-insert.html#SQL-ON-CONFLICT> · <https://www.postgresql.org/docs/current/explicit-locking.html#ADVISORY-LOCKS> | Carga idempotente; una sola corrida a la vez. |
| **uv — integración con Docker** | Cómo instalar dependencias con `uv.lock` dentro de una imagen. | <https://docs.astral.sh/uv/guides/integration/docker/> | Imagen única de aplicación con `uv sync --locked`. |
| **Metabase** | BI *open source* en contenedor. | <https://www.metabase.com/docs/latest/> | Entrega sin programar *frontend*; *auto-refresh*. |
| **Lucid — *Cómo elaborar diagramas de arquitectura*** | Tipos de diagramas (aplicación, integración, implementación, DevOps, datos). | <https://lucid.co/es/blog/como-elaborar-diagramas-de-arquitectura> | Diagramas de datos, aplicación e implementación (§4 y plan §2). |
| **Python `logging` — `TimedRotatingFileHandler`** | Logs con rotación diaria. | <https://docs.python.org/3/library/logging.handlers.html> | Observabilidad en archivo (§5.6). |
| **Notebook propio `0_test-fakestoreapi.ipynb`** | Exploración de FakeStoreAPI. | [notebooks/0_test-fakestoreapi.ipynb](../notebooks/0_test-fakestoreapi.ipynb) | Evidencia de las limitantes de §3.2. |

### 3.4 Estado actual (04/12/2026)

**Ya existe:**
- Repositorio con `src/`, `notebooks/`, `references/` y `data/` (ignorada en git), gestionado con `uv` y Python 3.14.
- Dependencias: `requests`, `confluent-kafka`, `pandas`, `SQLAlchemy`, `psycopg2-binary`, `python-dotenv` (y `faker`, que se retirará).
- Notebook 0 (exploración de FakeStoreAPI), la propuesta original y este RFC.

**Ya se probó (04/12/2026):**
- **`/rows` de REES46** responde sin autenticación: 100 filas por llamada en 0.29–1.37 s (~30.7 KB por página); `num_rows_total = 36,600,000` (`partial: true`); la fila 0 es del 2019-11-01 00:00Z y la fila 36,599,990 del 2019-11-16 13:18Z.
- **Parquet**: 10 archivos de 198–228 MB que se descargan sin *token*; `0000.parquet` pesa 197,715,989 bytes, y la fila 3,600,000 corresponde al 2019-11-03.
- **Estadísticas** (`/statistics`, 36.6 M filas): `view` 94.9 %, `cart` 4.1 %, `purchase` 1.0 %; `category_code` nulo 31.9 %, `brand` nulo 13.9 %, `user_session` nulo en 4 filas, `price` entre 0.0 y 2,574.07.
- `/filter` excede el *timeout* de 60 s, así que no se usa.

**Todavía no existe:** `docker-compose.yml`, scripts de ingesta, DDL, SQL de transformación, pruebas, registro de corridas ni tablero. El plan para construirlos está en [detailed_plan.md](detailed_plan.md).

## 4. Panorama (Overview)

El sistema corre en una laptop con **Docker Compose**: tres servicios de infraestructura (Kafka en modo KRaft, PostgreSQL 16 y Metabase) y tres servicios de aplicación (`producer`, `consumer`, `pipeline`) construidos desde una sola imagen con las dependencias de `uv.lock`.

Los datos vienen de **una fuente por dos vías**. Por **lote**, se descarga una sola vez el primer Parquet de REES46 (~3.6 M eventos del 1 al 3/11/2019) y se guarda intacto en *landing*. Por **flujo continuo**, el *producer* pide a la API `/rows` de Hugging Face las filas siguientes, desde el punto de control guardado, y publica cada una en el *topic* `eventos_navegacion` de Kafka. El *consumer* escribe los mensajes en archivos JSON Lines y solo después confirma el *offset*.

Cada 5 minutos, el **pipeline** carga los archivos nuevos de *landing* a **bronze** (sin transformar). Después ejecuta, en orden de dependencias, **un archivo SQL por tabla**: **silver** (tipado, limpieza, deduplicación y rechazos con motivo) y **gold** (modelo estrella y una vista por pregunta). Al final corre las **pruebas de filas malas**, calcula una huella de gold y deja **un registro por paso** en `meta.run_log`. **Metabase** lee las vistas de gold con un usuario de solo lectura.

### 4.1 Diagrama de arquitectura de datos

```mermaid
flowchart LR
    subgraph SRC["Fuente: REES46 en Hugging Face"]
        PQ["Parquet 0000.parquet<br/>~198 MB · ~3.6 M eventos"]
        API["API /rows<br/>100 filas por llamada<br/>36.6 M filas · 1–16 nov 2019"]
    end
    subgraph ING["Ingesta"]
        EB["extract_batch.py<br/>lote único"]
        PR["producer.py<br/>checkpoint row_idx"]
        K[("Kafka KRaft<br/>eventos_navegacion")]
        CO["consumer.py<br/>commit tras escribir"]
    end
    subgraph LND["Landing inmutable"]
        LB["landing/batch<br/>parquet + manifest"]
        LS["landing/stream<br/>JSONL"]
    end
    subgraph PG["PostgreSQL"]
        BR[("bronze")]
        SI[("silver")]
        GO[("gold")]
        ME[("meta: checkpoints<br/>run_log · test_results")]
    end
    MB["Metabase<br/>Gerente"]

    PQ --> EB --> LB --> BR
    API --> PR --> K --> CO --> LS --> BR
    BR -- "sql/silver/*.sql" --> SI -- "sql/gold/*.sql" --> GO --> MB
    ME -.- BR
    ME -.- SI
    ME -.- GO
    ME --> MB
```

### 4.2 Diagrama de arquitectura de aplicación (software)

```mermaid
flowchart TB
    MB["Metabase · presentación"]
    subgraph CLI["CLI pipeline-clickstream · orquestación"]
        P["pipeline.py<br/>candado · run · --loop · test"]
    end
    subgraph MOD["Módulos Python"]
        LB["load_bronze.py"]
        RU["runner.py<br/>orden por depends_on"]
        QA["quality.py"]
        RL["run_log.py"]
        EB["extract_batch.py"]
    end
    subgraph LONG["Procesos continuos"]
        PR["producer.py"]
        CO["consumer.py"]
    end
    subgraph SQLV["SQL versionado"]
        S["sql/silver/NN_tabla.sql"]
        G["sql/gold/NN_tabla.sql"]
        T["sql/tests/tNN.sql"]
    end
    PG[("PostgreSQL")]
    K[("Kafka")]
    FS[("data/landing")]
    HF["Hugging Face API"]

    P --> EB --> HF
    EB --> FS
    P --> LB --> PG
    LB --> FS
    P --> RU --> PG
    RU --> S
    RU --> G
    P --> QA --> T
    QA --> PG
    P --> RL --> PG
    PR --> HF
    PR --> K
    PR --> PG
    CO --> K
    CO --> FS
    MB --> PG
```

El diagrama de **implementación** (contenedores, red, puertos y volúmenes) y la tabla de responsabilidades de cada componente están en [detailed_plan.md §2](detailed_plan.md#2-arquitectura).

## 5. Diseño detallado

### 5.1 Fuentes de datos

| Vía | Qué es | Formato | Cómo se obtiene | Frecuencia | Volumen |
|---|---|---|---|---|---|
| **Lote histórico** | Primer archivo Parquet del *dataset* REES46 convertido por Hugging Face | Parquet (9 columnas) | `GET https://huggingface.co/datasets/<DS>/resolve/refs%2Fconvert%2Fparquet/default/partial-train/0000.parquet` con `requests` (*streaming*, 3 reintentos). Sin autenticación. | **Una vez**: el primer arranque, o con `--force-batch` | 197.7 MB; ~3.6 M eventos (conteo exacto en el `manifest.json`); 1–3/11/2019 |
| **Flujo continuo** | Filas siguientes, publicadas en Kafka por `producer.py` | JSON por mensaje (fila original + sobre) en el *topic* `eventos_navegacion` (3 particiones, retención 7 días, llave `user_session`) | `GET https://datasets-server.huggingface.co/rows?dataset=<DS>&config=default&split=train&offset=<N>&length=100`, con `N` tomado de `meta.checkpoints` | Continua, a `PRODUCER_EVENTS_PER_SEC` (por defecto 20; la API soporta ~70–350 filas/s) | ~350 B por mensaje; a 20 ev/s ≈ 1.7 M eventos/día ≈ 600 MB/día. Techo: fila 36,599,999 |

`<DS>` = `kevykibbz/ecommerce-behavior-data-from-multi-category-store_oct-nov_2019`.

**Esquema de la fila (REES46):** `event_time` (texto ISO, UTC), `event_type` (`view`/`cart`/`purchase`), `product_id`, `category_id`, `category_code` (jerarquía con puntos, p. ej. `electronics.smartphone`; puede ser nulo), `brand` (puede ser nulo), `price`, `user_id`, `user_session` (UUID).

**Llave del evento:** REES46 no trae un `event_id`. Se usa **`row_idx`**, la posición global de la fila en el *split*. Es la misma por las dos vías (Parquet: índice local + filas de los archivos anteriores; `/rows`: campo `row_idx` de la respuesta), así que un evento que llegara por ambas se reconoce como el mismo.

**Mensaje en Kafka (versión 1):**

```json
{
  "schema_version": 1,
  "fuente": "hf_rows",
  "row_idx": 3650412,
  "extraido_en": "2026-12-05T17:03:22.481Z",
  "row": {"event_time": "2019-11-03T10:12:07.000Z", "event_type": "cart", "product_id": 1004767,
          "category_id": 2053013555631882655, "category_code": "electronics.smartphone",
          "brand": "samsung", "price": 242.63, "user_id": 512386086,
          "user_session": "1a9a4b0a-0b0e-4d3a-9b2f-2d2c7f1d3e55"}
}
```

### 5.2 Preguntas de negocio y cómo se responde cada una

Todas las vistas viven en `gold`. `dim_tiempo` está en **UTC**, igual que la fuente (ver la pregunta 2 al revisor en §8.4). El resultado real de cada vista se documenta en §7 (criterio 10) para la presentación.

#### P1. ¿Cuáles son los 5 productos más vistos del día, y de qué categoría son?

- **Tablas y campos:** `fact_eventos.es_vista`; `dim_producto.product_id`, `marca`; `dim_categoria.nivel_1`, `category_code`; `dim_tiempo.fecha`.
- **«Del día»:** el último día con datos cargados (los eventos son de 2019; ver no objetivo 3). Con el *producer* activo, ese día avanza conforme llegan datos.
- **Decisión que apoya:** a qué productos y marcas mover presupuesto.

```sql
CREATE OR REPLACE VIEW gold.v_p1_top5_vistos_dia AS
WITH dia AS (
  SELECT max(t.fecha) AS fecha
  FROM gold.fact_eventos f JOIN gold.dim_tiempo t ON t.tiempo_key = f.tiempo_key
)
SELECT d.fecha, p.product_id, p.marca, c.nivel_1 AS categoria, c.category_code,
       SUM(f.es_vista) AS vistas
FROM gold.fact_eventos f
JOIN gold.dim_tiempo    t ON t.tiempo_key    = f.tiempo_key
JOIN dia                d ON d.fecha         = t.fecha
JOIN gold.dim_producto  p ON p.producto_key  = f.producto_key
JOIN gold.dim_categoria c ON c.categoria_key = p.categoria_key
GROUP BY d.fecha, p.product_id, p.marca, c.nivel_1, c.category_code
ORDER BY vistas DESC
LIMIT 5;
```

#### P2. ¿Qué categorías tienen muchas vistas pero una baja tasa de carrito o de compra?

- **Tablas y campos:** `fact_eventos.es_vista`, `es_carrito`, `es_compra`; `dim_categoria.nivel_1`.
- **Regla de alerta:** vistas por encima del promedio de categorías **y** tasa de compra por debajo del promedio.
- **`sin_clasificar`** (31.9 % de los eventos no traen `category_code`) se muestra como una fila propia y se excluye del cálculo de los promedios, para no sesgar la alerta.
- **Decisión que apoya:** dónde lanzar promociones o revisar precios.

```sql
CREATE OR REPLACE VIEW gold.v_p2_embudo_categoria AS
WITH c AS (
  SELECT cat.nivel_1 AS categoria,
         SUM(f.es_vista) AS vistas, SUM(f.es_carrito) AS carritos, SUM(f.es_compra) AS compras
  FROM gold.fact_eventos f
  JOIN gold.dim_producto  p   ON p.producto_key    = f.producto_key
  JOIN gold.dim_categoria cat ON cat.categoria_key = p.categoria_key
  GROUP BY cat.nivel_1
), r AS (
  SELECT *, carritos::numeric / NULLIF(vistas, 0) AS tasa_carrito,
            compras::numeric  / NULLIF(vistas, 0) AS tasa_compra
  FROM c
), prom AS (
  SELECT AVG(vistas) AS vistas_prom, AVG(tasa_compra) AS tasa_compra_prom
  FROM r WHERE categoria <> 'sin_clasificar'
)
SELECT r.categoria, r.vistas, r.carritos, r.compras,
       ROUND(r.tasa_carrito, 4) AS tasa_carrito, ROUND(r.tasa_compra, 4) AS tasa_compra,
       (r.categoria <> 'sin_clasificar'
        AND r.vistas > prom.vistas_prom AND r.tasa_compra < prom.tasa_compra_prom) AS alerta_abandono
FROM r CROSS JOIN prom
ORDER BY r.vistas DESC;
```

#### P3. ¿Cuáles son las horas pico de interacción?

- **Tablas y campos:** `fact_eventos` (conteo), `dim_tiempo.hora`, `dim_tiempo.fecha`.
- **Medida:** interacciones promedio por día en cada hora, para que una hora no pese más solo porque hubo más días con datos.
- **Decisión que apoya:** cuándo escalar infraestructura y programar campañas.

```sql
CREATE OR REPLACE VIEW gold.v_p3_horas_pico AS
SELECT t.hora AS hora_utc,
       COUNT(*)                AS interacciones,
       COUNT(DISTINCT t.fecha) AS dias,
       ROUND(COUNT(*)::numeric / COUNT(DISTINCT t.fecha), 1) AS promedio_por_dia
FROM gold.fact_eventos f
JOIN gold.dim_tiempo t ON t.tiempo_key = f.tiempo_key
GROUP BY t.hora
ORDER BY promedio_por_dia DESC;
```

#### P4. ¿Cuál es el precio promedio de lo que se compra frente a lo que solo se ve y se abandona?

- **Tablas y campos:** `fact_eventos.sesion_id`, `producto_key`, `es_vista`, `es_compra`, `precio` (precio **al momento del evento**), `ts_evento`.
- **Definición operativa:** la unidad es el par (sesión, producto). **Comprado** = el par tiene al menos un `purchase`. **Visto y abandonado** = tiene `view` y ningún `purchase` (incluye los que llegaron al carrito). Solo cuentan las **sesiones cerradas**: sin eventos en los 30 min anteriores al último evento cargado. Como los datos son históricos, la referencia es `max(ts_evento)` y no `now()`.
- **Decisión que apoya:** si hay barrera de precio (descuentos, meses sin intereses).

```sql
CREATE OR REPLACE VIEW gold.v_p4_precio_compra_vs_abandono AS
WITH corte AS (SELECT max(ts_evento) - interval '30 minutes' AS ts FROM gold.fact_eventos),
sesiones_cerradas AS (
  SELECT sesion_id FROM gold.fact_eventos
  GROUP BY sesion_id HAVING max(ts_evento) < (SELECT ts FROM corte)
), pares AS (
  SELECT f.sesion_id, f.producto_key,
         MAX(f.es_vista) AS vio, MAX(f.es_compra) AS compro, AVG(f.precio) AS precio
  FROM gold.fact_eventos f JOIN sesiones_cerradas s USING (sesion_id)
  GROUP BY f.sesion_id, f.producto_key
)
SELECT CASE WHEN compro = 1 THEN 'comprado' ELSE 'visto y abandonado' END AS grupo,
       COUNT(*)              AS pares_sesion_producto,
       ROUND(AVG(precio), 2) AS precio_promedio,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY precio) AS precio_mediana
FROM pares
WHERE vio = 1 OR compro = 1
GROUP BY 1;
```

> Se reporta también la mediana porque los precios están muy sesgados (en las 36.6 M filas indexadas: máximo 2,574.07, mediana 170.66, media 299.26): el promedio está muy cargado por los productos caros.

### 5.3 Modelo de datos

Esquemas en PostgreSQL: **`bronze`** (crudo), **`silver`** (limpio y conformado), **`gold`** (estrella y vistas de negocio), **`meta`** (control y observabilidad).

```mermaid
erDiagram
    DIM_TIEMPO    ||--o{ FACT_EVENTOS : tiempo_key
    DIM_PRODUCTO  ||--o{ FACT_EVENTOS : producto_key
    DIM_USUARIO   ||--o{ FACT_EVENTOS : usuario_key
    DIM_CATEGORIA ||--o{ DIM_PRODUCTO : categoria_key
    FACT_EVENTOS {
        bigint row_idx PK
        int tiempo_key FK
        int producto_key FK
        int usuario_key FK
        uuid sesion_id
        timestamptz ts_evento
        varchar tipo_evento
        smallint es_vista
        smallint es_carrito
        smallint es_compra
        numeric precio
        numeric monto_compra
        bigint bronze_id
        uuid run_id
        timestamptz cargado_en
    }
    DIM_PRODUCTO {
        int producto_key PK
        bigint product_id UK
        int categoria_key FK
        varchar marca
        char hash_atributos
        timestamptz actualizado_en
    }
    DIM_CATEGORIA {
        int categoria_key PK
        bigint category_id UK
        varchar category_code
        varchar nivel_1
        varchar nivel_2
        varchar nivel_3
    }
    DIM_USUARIO {
        int usuario_key PK
        bigint user_id UK
        timestamptz primer_evento
        timestamptz ultimo_evento
    }
    DIM_TIEMPO {
        int tiempo_key PK
        date fecha
        smallint hora
        smallint dia_semana
        varchar nombre_dia
        boolean es_fin_semana
    }
```

#### Tabla de hechos `gold.fact_eventos`

- **Grano:** **una fila por evento válido de navegación** (una vista, un agregar al carrito o una compra), identificada por `row_idx`. Es el grano más fino; cualquier agregado se obtiene sumando.
- **Llaves:** `row_idx` (natural, PK, garantiza la idempotencia) y FKs a tiempo, producto y usuario.
- **Dimensiones degeneradas:** `sesion_id`, `tipo_evento`.
- **Medidas:**

| Medida | Tipo | Aditividad | Definición |
|---|---|---|---|
| `es_vista` / `es_carrito` / `es_compra` | 0/1 | Aditiva | 1 según `event_type` |
| `precio` | numeric(10,2) | No aditiva (promediable) | Precio del producto **en el momento del evento**, tal como lo trae REES46 |
| `monto_compra` | numeric(12,2) | Aditiva | `precio` si es compra, 0 si no (REES46 no trae cantidad: cada `purchase` es una unidad) |

- **Linaje:** `bronze_id`, `run_id`, `extraido_en` (cuándo se leyó de la API; nulo en el lote), `cargado_en`.
- **Índices:** `(tiempo_key)`, `(producto_key)`, `(sesion_id)`.

#### Dimensiones y qué pasa cuando cambian

| Dimensión | Llave natural | Columnas | Fuente | Si cambia un atributo |
|---|---|---|---|---|
| `gold.dim_tiempo` | `tiempo_key = YYYYMMDDHH` | `fecha`, `hora`, `dia_semana`, `nombre_dia`, `es_fin_semana` | `generate_series` en el DDL (2019-10-01 a 2019-12-31, por hora) | **Tipo 0:** no cambia nunca. |
| `gold.dim_categoria` | `category_id` | `category_code`, `nivel_1`, `nivel_2`, `nivel_3` | `silver.categorias` | **SCD 1:** se sobrescribe. Un `category_code` que pasa de nulo a un valor reclasifica de `sin_clasificar` a su categoría todos los hechos de esa categoría. Es lo deseado: el gerente quiere ver la clasificación vigente. |
| `gold.dim_producto` | `product_id` | `categoria_key`, `marca`, `hash_atributos`, `actualizado_en` | `silver.productos` | **SCD 1** con `hash_atributos`: solo se actualiza si cambió la marca o la categoría, así `actualizado_en` marca un cambio real. **El precio no está aquí:** cambia con frecuencia en REES46 y vive en el hecho, así que P4 es correcta aunque el precio cambie. |
| `gold.dim_usuario` | `user_id` | `primer_evento`, `ultimo_evento` | `silver.usuarios` | **SCD 1:** `primer_evento` solo puede bajar y `ultimo_evento` solo subir (`LEAST`/`GREATEST`). |

**¿Por qué no SCD 2?** Ninguna pregunta pide «cómo era antes». La historia completa queda en bronze y en *landing*, así que si mañana hiciera falta SCD 2 se reconstruye reprocesando.

**Miembros tardíos:** como el producto, la categoría y el usuario se derivan **de los mismos eventos**, toda fila válida de silver trae sus llaves naturales. Las dimensiones se cargan antes que el hecho en la misma corrida (orden de dependencias), así que no hay hechos huérfanos. La prueba t06 lo verifica.

#### Bronze, silver y meta

| Tabla | Grano / contenido |
|---|---|
| `bronze.eventos_raw` | Una fila por línea de *landing*, con todas las columnas como `text` + `row_idx`, `fuente` (`hf_parquet`/`hf_rows`), `archivo_origen`, `kafka_particion`, `kafka_offset`, `extraido_en`, `ingestado_en`, `payload_invalido`. *Append-only*. |
| `silver.eventos` | Una fila por evento válido y único. PK `row_idx`; `UNIQUE (user_session, product_id, event_type, event_time)`. |
| `silver.eventos_rechazados` | Una fila por fila de bronze rechazada, con su `motivo`, `row_idx` y `bronze_id`. |
| `silver.categorias`, `silver.productos`, `silver.usuarios` | Último estado conocido por llave natural. |
| `meta.checkpoints` | `nombre` → `valor` (siguiente `offset` del *producer*; último `bronze_id`/`silver_id` procesado por cada tabla). |
| `meta.archivos_procesados` | Archivos de *landing* ya cargados a bronze (`sha256`, filas, `run_id`). |
| `meta.run_log` | Una fila por paso de cada corrida (§5.6). |
| `meta.test_results` | Una fila por prueba de cada corrida (§5.5). |

### 5.4 Cada etapa del flujo

Para cada etapa: qué hace, con qué herramienta, cada cuánto corre, **qué pasa si falla a la mitad** y **qué pasa si se corre dos veces**.

#### 5.4.1 Lote histórico — `extract_batch.py`

| Aspecto | Decisión |
|---|---|
| **Qué hace** | Descarga `0000.parquet` sin modificarlo a `data/landing/batch/` y escribe `manifest.json` (URL, *sha256*, bytes, `num_rows`, `row_idx_ini=0`, `row_idx_fin`, `descargado_en`). Si no existe, inicializa `meta.checkpoints['producer_rows'] = row_idx_fin + 1` para que el flujo continuo empiece justo después del lote. |
| **Herramienta** | `requests` (descarga en *streaming*, *timeout* 30 s, 3 reintentos con *backoff*), `pyarrow` para leer `num_rows` de los metadatos. |
| **Cada cuánto** | Una vez (primer arranque), o con `--force-batch`. |
| **Si falla a la mitad** | Escribe a `*.tmp` y solo hace `os.replace` si el tamaño coincide con `Content-Length`: nunca queda un Parquet a medias. Si fallan los reintentos: paso en `FALLO`; el resto del *pipeline* sigue con lo que ya está en *landing* y la corrida termina en `FALLO`, salida 1. |
| **Si se corre dos veces** | Si el `manifest.json` y el archivo existen, se omite (`estado=OMITIDO`). No reinicia el punto de control del *producer* (solo se crea si no existe). |

#### 5.4.2 Flujo continuo — `producer.py`

| Aspecto | Decisión |
|---|---|
| **Qué hace** | Lee `producer_rows` → `GET /rows?offset=N&length=100` → publica cada fila en un sobre (§5.1) → `flush()` → si **todas** se confirmaron, actualiza `producer_rows = N + filas_recibidas`. Controla el ritmo con `PRODUCER_EVENTS_PER_SEC`. Se detiene con `fuente_agotada` al llegar a la fila 36,599,999. `--max-rows N` limita la corrida (para la demo). |
| **Herramienta** | `requests` + `confluent-kafka` `Producer` (`acks=all`, `enable.idempotence=true`, `linger.ms=50`, `compression.type=lz4`), llave = `user_session`; `SQLAlchemy` para el punto de control. |
| **Cada cuánto** | Proceso continuo (servicio `producer` en Compose). |
| **Si falla a la mitad** | 429/5xx de HF: *backoff* exponencial (2 → 60 s) sin avanzar el punto de control. Si Kafka rechaza algún mensaje de la página, el punto de control **no avanza** y la página se repite completa (*at-least-once*). Ctrl+C / `SIGTERM`: `flush()` y guarda el punto de control antes de salir. |
| **Si se corre dos veces** | Dos instancias pelearían por el mismo punto de control, así que el *producer* toma `pg_try_advisory_lock(producer)` y la segunda instancia termina con `OMITIDO_CANDADO`. Si una página se publica dos veces (caída entre la confirmación de Kafka y la escritura del punto de control), silver la deduplica por `row_idx`. |

#### 5.4.3 Ingesta del *stream* — `consumer.py`

| Aspecto | Decisión |
|---|---|
| **Qué hace** | Lee `eventos_navegacion` y escribe el **valor original de cada mensaje** (una línea por mensaje) en `data/landing/stream/fecha=YYYY-MM-DD/eventos_p<part>_o<ini>-<fin>.jsonl`, con un `.meta.json` hermano (partición, rango de *offsets*, *timestamp* del *broker*). |
| **Herramienta** | `confluent-kafka` `Consumer`, `group.id=landing-writer`, `enable.auto.commit=false`, `auto.offset.reset=earliest`. |
| **Cada cuánto** | Continuo; *flush* cada **1,000 mensajes, 60 s, o 15 s sin mensajes nuevos**, lo que ocurra primero (también al perder particiones en un *rebalance* y al cerrar). |
| **Si falla a la mitad** | Orden estricto: `*.tmp` → `fsync` → `os.replace` → `commit(asynchronous=False)`. Si muere antes de confirmar, Kafka vuelve a entregar desde el último *offset* confirmado. **El lote reentregado puede cortar en otro *offset*** (porque el *flush* también depende del tiempo), así que puede aparecer un archivo con otro nombre que **se traslapa** con uno ya escrito. No se pierde nada, y el traslape se resuelve en silver por `row_idx` (motivo `duplicado_row_idx`, contado en el registro). Kafka retiene los mensajes 7 días. |
| **Si se corre dos veces** | Dos instancias en el mismo grupo se reparten las particiones; al reiniciar, continúa desde el *offset* confirmado. |

#### 5.4.4 *Landing* → bronze — `load_bronze.py`

| Aspecto | Decisión |
|---|---|
| **Qué hace** | Lista los archivos de `data/landing/` que no están en `meta.archivos_procesados`. Parquet: lo lee con `pyarrow` por lotes de 200 k filas y calcula `row_idx`. JSONL: una fila por línea, y si la línea no es JSON válido la guarda con `payload_invalido=true` y el texto en `payload_texto`. Inserta con `COPY` a `bronze.eventos_raw`, **sin transformar** (todo `text`). |
| **Herramienta** | `pandas`/`pyarrow`, `psycopg2` (`copy_expert`), `SQLAlchemy`. |
| **Cada cuánto** | Primer paso de cada corrida del *pipeline* (cada 5 min). |
| **Si falla a la mitad** | Un archivo = una transacción (`COPY` + registro en `meta.archivos_procesados`). Si falla, `ROLLBACK`: el archivo no queda a medias ni marcado, y la siguiente corrida lo repite. |
| **Si se corre dos veces** | Los archivos ya registrados se omiten → 0 filas leídas. `pipeline-clickstream rebuild --si` vacía bronze, silver y gold y recarga todo *landing* (objetivo 4). |

#### 5.4.5 Bronze → silver — `sql/silver/*.sql` vía `runner.py`

Un archivo por tabla, con una cabecera que el *runner* lee para ordenarlos:

```sql
-- table: silver.eventos
-- depends_on: bronze.eventos_raw
```

| Orden | Archivo | Qué hace |
|---|---|---|
| 1 | `10_eventos.sql` | Lee bronze con `bronze_id > checkpoint`. **Tipado:** `event_time` → `timestamptz`; `price` → `numeric(10,2)`; ids → `bigint`; `user_session` → `uuid`. **Normaliza** `event_type` (minúsculas, sin espacios). **Excluye** las filas que cumplen alguna regla de rechazo (expresión compartida con `11_`). **Deduplica** dentro del lote: **(a)** por `row_idx` y **(b)** por (`user_session`, `product_id`, `event_type`, `event_time`), conservando el `row_idx` menor (**doble clic**). Inserta con `ON CONFLICT DO NOTHING` sobre la PK `row_idx` y sobre el `UNIQUE` de **(b)**, así que **un doble clic que cae en micro-lotes distintos también se descarta**. Actualiza su punto de control en la misma transacción. |
| 2 | `11_eventos_rechazados.sql` | Para el mismo rango de bronze: toda fila que no quedó en `silver.eventos` se registra con su `motivo`: `payload_invalido`, `campo_nulo`, `tipo_evento_invalido`, `formato_invalido` (id no numérico, `user_session` que no es UUID, fecha ilegible), `precio_invalido` (≤ 0, > 100,000 o no numérico), `fecha_fuera_de_rango`, `duplicado_row_idx` o `doble_clic`. Las reglas viven en un solo lugar, la función `silver.f_bronze_validado(desde, hasta)`, compartida por `10_` y `11_`; gana la primera que aplica. Es función y no vista porque, como vista, PostgreSQL repetía el `CASE` de validación en cada columna tipada (~10 veces por fila) y la carga inicial tardaba decenas de minutos. **Cada clic conserva su `row_idx` propio aunque se rechace** (comentario #28), así que se puede rastrear hasta el archivo de *landing* y el mensaje de Kafka. |
| 3 | `20_categorias.sql` | `category_id` → `category_code`, partido en `nivel_1`, `nivel_2` y `nivel_3`. Un código nulo pasa a `sin_clasificar`. *Upsert* por `category_id`. |
| 4 | `21_productos.sql` | Último estado por `product_id`: `brand` (nulo → `sin_marca`), `category_id`, `ultimo_precio`, `visto_ultima_vez`. *Upsert* solo si cambió algo. |
| 5 | `22_usuarios.sql` | `user_id`, `primer_evento`, `ultimo_evento`. *Upsert* con `LEAST`/`GREATEST`. |

**Si falla a la mitad:** cada archivo corre en su propia transacción, junto con la actualización de su punto de control. Si uno falla, se revierte solo ese archivo y **no se ejecuta nada de lo que depende de él**. Estado `FALLO`, salida 1, y la siguiente corrida retoma desde el último punto de control confirmado.
**Si se corre dos veces:** no hay `bronze_id` nuevos → 0 leídas. Aun forzando con `--reprocess`, `ON CONFLICT` y los *upserts* con comparación dejan silver igual.

#### 5.4.6 Silver → gold — `sql/gold/*.sql` vía `runner.py`

| Orden | Archivo | Depende de |
|---|---|---|
| 1 | `10_dim_categoria.sql` | `silver.categorias` |
| 2 | `11_dim_producto.sql` | `silver.productos`, `gold.dim_categoria` |
| 3 | `12_dim_usuario.sql` | `silver.usuarios` |
| 4 | `20_fact_eventos.sql` | `silver.eventos`, `gold.dim_producto`, `gold.dim_usuario`, `gold.dim_tiempo` |
| 5 | `30_v_p1…33_v_p4`, `34_v_salud.sql` | `gold.fact_eventos`, dimensiones, `meta.run_log` |

```sql
-- table: gold.fact_eventos
-- depends_on: silver.eventos, gold.dim_producto, gold.dim_usuario, gold.dim_tiempo
INSERT INTO gold.fact_eventos (row_idx, tiempo_key, producto_key, usuario_key, sesion_id, ts_evento,
       tipo_evento, es_vista, es_carrito, es_compra, precio, monto_compra, bronze_id, run_id)
SELECT e.row_idx,
       to_char(e.event_time AT TIME ZONE 'UTC', 'YYYYMMDDHH24')::int,
       p.producto_key, u.usuario_key, e.user_session, e.event_time, e.event_type,
       (e.event_type = 'view')::int, (e.event_type = 'cart')::int, (e.event_type = 'purchase')::int,
       e.price, CASE WHEN e.event_type = 'purchase' THEN e.price ELSE 0 END,
       e.bronze_id, :run_id
FROM silver.eventos e
JOIN gold.dim_producto p ON p.product_id = e.product_id
JOIN gold.dim_usuario  u ON u.user_id    = e.user_id
WHERE e.silver_id > :checkpoint
ON CONFLICT (row_idx) DO NOTHING;
```

**Si falla a la mitad:** igual que silver: cada archivo es una transacción y la cadena se detiene en el primero que falla. Gold nunca se construye sobre una dimensión a medias.
**Si se corre dos veces:** 0 filas nuevas. Con `--reprocess`, `ON CONFLICT (row_idx) DO NOTHING` y los *upserts* con `hash_atributos` dejan gold igual. **Prueba:** al final de cada corrida se guarda una **huella** de gold en `meta.run_log.detalle`: por tabla, `count(*)` y la suma de un hash md5 (60 bits) de cada fila calculado sobre columnas de negocio y llaves naturales (no sobre llaves sustitutas ni marcas de carga), de modo que no depende del orden ni de los ids generados. `pipeline-clickstream huella` la imprime; la demo compara las de dos corridas seguidas.

#### 5.4.7 Orquestación — `pipeline.py` (CLI `pipeline-clickstream`)

```text
pipeline-clickstream run [--loop SEGUNDOS] [--reprocess] [--force-batch]
  └─ pg_try_advisory_lock(pipeline)   → si está tomado: OMITIDA_CANDADO, salida 0
  └─ run_id = uuid4; registrar inicio en meta.run_log
  └─ extract_batch      (solo si no hay manifest o --force-batch)
  └─ load_bronze        (archivos pendientes)
  └─ runner silver      (orden topológico de sql/silver)
  └─ runner gold        (orden topológico de sql/gold)
  └─ quality            (sql/tests → meta.test_results)
  └─ huella de gold, RESUMEN, liberar candado
  └─ si --loop: dormir y repetir
pipeline-clickstream init | extract-batch | test | status | huella | orden | inject-bad | rebuild --si | metabase-setup
```

`producer` y `consumer` son procesos aparte. El *pipeline* solo depende de lo que ya está en *landing*, así que funciona aunque ellos estén detenidos.

#### 5.4.8 Entrega — Metabase

| Aspecto | Decisión |
|---|---|
| **Qué hace** | Tablero «Clickstream — Gerencia»: P1 (tabla), P2 (barras de tasa de compra por categoría, con la alerta resaltada), P3 (barras por hora UTC), P4 (promedio y mediana por grupo) y **Salud** (última corrida, estado, filas, frescura, pruebas fallidas). |
| **Herramienta** | `metabase/metabase` conectado con el rol `metabase_ro` (solo `SELECT` sobre `gold` y `meta`). El tablero se define en `metabase/dashboard.json` y el servicio de una sola vez `metabase-setup` lo crea por la API REST (admin, conexión, tarjetas y posiciones), así que un clon limpio lo tiene sin pasos manuales. |
| **Cada cuánto** | *Auto-refresh* de 1 min; los datos cambian cada 5 min. |
| **Si falla** | Las cargas son transaccionales, así que Metabase nunca ve una corrida a medias. Si Metabase cae, el *pipeline* sigue. |
| **Si se corre dos veces** | Solo lee. |

### 5.5 Calidad: pruebas que buscan filas malas

Cada prueba es un archivo `sql/tests/tNN_*.sql` con un `SELECT` que **devuelve las filas malas**: 0 filas = OK. `quality.py` guarda en `meta.test_results` el número de filas malas y una muestra de 5 en `jsonb`. Si falla una prueba bloqueante, la corrida termina con estado `FALLO_CALIDAD` y salida 1. **Gold no se revierte**, porque ya es consistente transacción por transacción; la prueba avisa y la muestra dice qué revisar.

| # | Busca | Capa | Severidad |
|---|---|---|---|
| t01 | Campos obligatorios nulos (`event_time`, `event_type`, `product_id`, `category_id`, `price`, `user_id`, `user_session`) | silver | Bloqueante |
| t02 | `event_type` fuera de {`view`, `cart`, `purchase`} | silver | Bloqueante |
| t03 | `price` ≤ 0 o > 100,000 | silver | Bloqueante |
| t04 | Más de una fila por (`user_session`, `product_id`, `event_type`, `event_time`): doble clic | silver | Bloqueante |
| t05 | `row_idx` duplicado en `fact_eventos` | gold | Bloqueante |
| t06 | Hechos con FK sin dimensión (producto, usuario o tiempo) | gold | Bloqueante |
| t07 | `es_vista + es_carrito + es_compra <> 1`, o `monto_compra <> 0` en un evento que no es compra | gold | Bloqueante |
| t08 | Conciliación: cada fila de bronze ya procesada está **exactamente una vez** en `silver.eventos` o en `silver.eventos_rechazados` | silver | Bloqueante |
| t09 | `event_time` fuera de [2019-10-01, 2019-12-01) | silver | Bloqueante |
| t10 | Corrida con > 5 % de filas rechazadas | meta | Advertencia |
| t11 | Frescura: `now() − max(extraido_en)` de lo cargado > **6 min** con el *producer* activo | meta | Advertencia |

Los datos reales ya traen casos que estas pruebas deben atrapar antes de silver (`user_session` nulo, `price = 0`). Además, `pipeline-clickstream inject-bad` escribe en *landing* un archivo con 8 filas malas, una por motivo, que recorren el camino normal (bronze → silver) para demostrar que se rechazan con el motivo correcto. `pytest` (38 casos en `tests/`) cubre el orden topológico y la detección de ciclos del *runner*, la escritura atómica ante fallos y cada regla de rechazo contra PostgreSQL real dentro de una transacción que se revierte.

### 5.6 Observabilidad: registro de corridas

**`meta.run_log`:** una fila por paso de cada corrida.

| Columna | Contenido |
|---|---|
| `run_id`, `paso` | p. ej. `load_bronze`, `silver.eventos`, `gold.fact_eventos`, `quality`, `RESUMEN` |
| `inicio`, `fin`, `duracion_s` | Hora UTC de inicio y fin del paso |
| `filas_leidas`, `filas_escritas`, `filas_rechazadas` | Conteos del paso |
| `estado` | `OK`, `OK_CON_ADVERTENCIAS`, `OMITIDO`, `FALLO`, `FALLO_CALIDAD`, `OMITIDA_CANDADO` |
| `error` | Tipo y mensaje de la excepción |
| `detalle` (`jsonb`) | Rechazos por motivo, punto de control antes y después, huella de gold, `git` *short hash*, parámetros |

**Archivos:** `logs/pipeline.log`, `logs/producer.log`, `logs/consumer.log`, con rotación diaria a medianoche UTC (`TimedRotatingFileHandler`, 14 días; los anteriores quedan como `pipeline.log.AAAA-MM-DD`). Una línea por mensaje con campos `clave=valor`:

```text
<ts UTC> | <NIVEL> | run_id=<uuid8> | paso=<paso> | <evento> | k1=v1 k2=v2 ...
```

*Ejemplo ilustrativo (los números no son medidos):*

```text
2026-12-06T18:05:00.012Z | INFO | run_id=7f3a9c1e | paso=pipeline       | inicio | git=a1b2c3d loop=300 archivos_pendientes=6
2026-12-06T18:05:00.640Z | INFO | run_id=7f3a9c1e | paso=load_bronze    | fin | archivos=6 leidas=5832 escritas=5832 rechazadas=0 dur_s=0.63
2026-12-06T18:05:01.420Z | INFO | run_id=7f3a9c1e | paso=silver.eventos | fin | leidas=5832 escritas=5641 rechazadas=191 (doble_clic=118 duplicado_row_idx=12 campo_nulo=6 precio_invalido=55) checkpoint=8812300->8818132 dur_s=0.78
2026-12-06T18:05:02.107Z | INFO | run_id=7f3a9c1e | paso=gold.fact_eventos | fin | leidas=5641 escritas=5641 rechazadas=0 dur_s=0.69
2026-12-06T18:05:02.190Z | INFO | run_id=7f3a9c1e | paso=quality        | fin | pruebas=11 ok=11 fallas=0 advertencias=0
2026-12-06T18:05:02.192Z | INFO | run_id=7f3a9c1e | paso=RESUMEN        | estado=OK dur_s=2.18 leidas=5832 escritas=5641 rechazadas=191 huella_gold=9c1e…
```

El **producer** registra cada minuto: páginas pedidas, filas recibidas, publicadas, confirmadas y fallidas, reintentos HTTP y punto de control. El **consumer** registra en cada *flush*: archivos, mensajes, rango de *offsets* por partición, *lag* y cada *commit*.

Con esto se responde sin abrir el código: ¿corrió?, ¿cuándo?, ¿cuánto tardó?, ¿cuánto leyó, escribió y rechazó y por qué?, ¿qué falló y en qué paso?

### 5.7 Estructura del repositorio

```text
pipeline_clickstream/
├── docker-compose.yml · docker/app.Dockerfile · .env (opcional, ignorado)
├── pyproject.toml · uv.lock · README.md
├── data/landing/{batch,stream}/     # ignorado en git
├── logs/                            # ignorado en git
├── metabase/                        # definición exportada del tablero
├── sql/
│   ├── ddl/      00_schemas · 01_bronze · 02_silver · 03_gold · 04_meta · 05_dim_tiempo · 06_roles
│   ├── silver/   10_eventos · 11_eventos_rechazados · 20_categorias · 21_productos · 22_usuarios
│   ├── gold/     10_dim_categoria · 11_dim_producto · 12_dim_usuario · 20_fact_eventos · 30–34 vistas
│   └── tests/    t01 … t11
├── src/pipeline_clickstream/
│   ├── config.py · db.py · ddl.py · io_utils.py · logging_setup.py · run_log.py
│   ├── extract_batch.py · producer.py · consumer.py · load_bronze.py · inject.py
│   └── runner.py · quality.py · fingerprint.py · pipeline.py · metabase_setup.py
├── tests/  test_runner · test_io_utils · test_reglas_silver (pytest)
├── notebooks/  0_test-fakestoreapi.ipynb · 1_eda_rees46.ipynb
└── references/ rfc.md · detailed_plan.md · guia.md · documentacion.md · Criterios.pdf
```

---

## 6. Propuestas de implementación

Las tres propuestas comparten la **fuente (§5.1)**, las **preguntas (§5.2)** y el **modelo (§5.3)**. Cambian las herramientas y la forma de construir cada pieza.

### Propuesta A — Python para mover datos + Kafka + SQL por tabla en PostgreSQL (elegida)

| Pieza | Herramienta |
|---|---|
| Infraestructura | Docker Compose: Kafka (KRaft), PostgreSQL 16, Metabase + imagen de aplicación con `uv` |
| Lote | `requests` + `pyarrow` → *landing* |
| *Streaming* | `producer.py` (`/rows` → Kafka) y `consumer.py` (Kafka → JSONL) |
| Bronze | `load_bronze.py` con `COPY` |
| Silver / gold | Un `.sql` por tabla + `runner.py` (orden topológico por `depends_on`) |
| Calidad | `sql/tests/*.sql` + `pytest` |
| Orquestación | CLI `pipeline-clickstream run --loop 300` con *advisory lock* |
| Entrega | Metabase |

- **Para cambiar algo:** una métrica nueva = editar un `.sql` de gold (o agregar una vista). Una tabla nueva = un archivo con su `depends_on`, sin tocar Python.
- **Ventaja principal:** cumple cada criterio con piezas pequeñas y legibles. La transformación vive en archivos versionados, uno por tabla, como pide el criterio. Los conteos para el registro salen directo de cada transacción.
- **Desventaja principal:** el *runner* es código propio: hay que escribir el orden topológico, el manejo de transacciones y los puntos de control que dbt o Airflow darían hechos.

### Propuesta B — Spark Structured Streaming + dbt + Airflow

| Pieza | Herramienta |
|---|---|
| *Streaming* | Spark lee Kafka y escribe bronze con *checkpoint* |
| Silver / gold | Modelos dbt incrementales (`unique_key`), uno por tabla; tests de dbt |
| Orquestación | DAG de Airflow cada 5 min |

- **Ventaja principal:** escala a volúmenes reales; dbt da linaje, documentación y pruebas declarativas casi gratis.
- **Desventaja principal:** ~8 contenedores (JVM de Spark, Airflow con su propia base) para unos millones de filas, y tres herramientas nuevas. Con 2 días restantes y una persona, el riesgo de no terminar es alto. Además, `dbt-core` podría no soportar Python 3.14.

### Propuesta C — Solo lotes incrementales, sin Kafka

| Pieza | Herramienta |
|---|---|
| Ingesta | Cada corrida pide a `/rows` las siguientes N filas desde el punto de control y las escribe directo en *landing*/bronze |
| Resto | Igual que A |

- **Ventaja principal:** lo más simple: dos contenedores menos y sin semánticas de entrega que razonar.
- **Desventaja principal:** abandona el objetivo de **ingesta en tiempo real** con un *buffer* durable, que es parte central de la propuesta (fuentes heterogéneas, sin pérdida de mensajes ante picos).

### Comparación

| Criterio | A | B | C |
|---|---|---|---|
| Latencia de datos | ≤ 6 min | ~1 min | ≤ 5 min (al ritmo del lote) |
| Contenedores | 6 (3 infra + 3 app, misma imagen) | ~8–9 | 4 |
| Herramientas nuevas | 0 (`pyarrow` es una librería) | Spark, dbt, Airflow | 0 |
| «Un archivo por tabla, en orden» | Sí (`sql/*` + `runner`) | Sí (dbt) | Sí |
| Ingesta *streaming* | Sí | Sí | No |
| Riesgo de no terminar antes del 06/12 | Medio | Alto | Bajo |

### Decisión: **Propuesta A**

1. **Las preguntas no piden más:** decisiones que se toman en horas; ≤ 6 min de frescura alcanza (B no cambia ninguna decisión).
2. **El volumen es moderado:** ~3.6 M eventos de arranque más el flujo continuo; PostgreSQL con `COPY` e `INSERT … SELECT` lo resuelve en minutos en una laptop.
3. **Se conserva el *streaming*** (C lo pierde) con Kafka como *buffer* durable.
4. **Cumple cada criterio de evaluación** con piezas que una sola persona puede explicar sin mostrar código.
5. **Tiempo:** quedan 2 días; A no requiere aprender herramientas nuevas.

**Salida de escape:** como *landing* y bronze conservan todo en crudo, los `.sql` de silver y gold se pueden migrar a modelos dbt (pieza de B) sin tocar ingesta, modelo ni tablero.

---

## 7. Criterios de éxito

Criterio principal: **el flujo funciona de punta a punta desde un clon limpio.** La columna «Valor obtenido» se llena con mediciones reales antes de la presentación.

| # | Criterio | Cómo se mide | Valor esperado | Valor obtenido |
|---|---|---|---|---|
| 1 | **Reproducible desde cero** | Clon limpio → `docker compose up -d`; se cronometra hasta ver P1–P4 en el tablero, sin pasos fuera del README | ≤ 20 min (incluye construir la imagen y descargar ~198 MB) | **≈ 8 min:** servicios arriba en 64 s + primera corrida de 392 s (06/12/2026) |
| 2 | **Acceso a la fuente** | Log de `extract_batch` y del *producer*: status, bytes, filas, latencia | 200 sin credenciales; Parquet completo; `/rows` ≤ 2 s por página | **200 sin credenciales; Parquet 197,715,989 B; `/rows` 0.29–1.37 s por 100 filas** (04/12/2026) |
| 3 | **Sin pérdida de mensajes** | `row_idx` confirmados por el *producer* vs. `row_idx` únicos en `landing/stream`, con el *consumer* activo y repitiendo con `docker kill consumer` a mitad | Diferencia = 0 en ambas pruebas | **0 y 0** (28,500 y 30,500 filas; la segunda con `docker compose kill consumer`) |
| 4 | **Reprocesable desde *landing*** | `rebuild --si` (y `run --reprocess`) y comparar huellas de gold | Huellas idénticas | **Idénticas:** `600cae3ab88bde58` antes y después de `rebuild --si` (453 s); `--reprocess` (230–243 s): misma huella, y solo los 3,974 rechazos reales en el conteo |
| 5 | **Incremental e idempotente** | Corrida 1 tras publicar N filas nuevas; corrida 2 inmediata. Se comparan `meta.run_log` y las huellas de gold | Corrida 1: `leidas = N`. Corrida 2: `leidas = 0`, `escritas = 0`, huella de gold idéntica | **Corrida 1:** `leidas=3900`; **corrida 2:** `leidas=0 escritas=0`, huella `70b142fb9996f524` en ambas |
| 6 | **Conciliación** | Prueba t08 | 100 % de los pasos cuadran | **t08 = 0 filas** en todas las corridas |
| 7 | **Integridad del modelo** | Pruebas t05, t06, t07 | 0, 0 y 0 filas malas | **0, 0 y 0** |
| 8 | **Frescura** | Tarjeta de Salud y prueba t11: `now() − max(extraido_en)` de lo cargado, con *producer* activo y `--loop 300` | ≤ 6 min (5 de micro-lote + 1 de *flush*); **mismo umbral en t11** | **t11 OK** en los ciclos de 5 min; ADVERTENCIA solo en la carga inicial (dura 6.5 min) |
| 9 | **Rendimiento** | `duracion_s` en `meta.run_log`: carga inicial (~3.6 M filas) y micro-lote normal (~6,000 filas a 20 ev/s); tiempo de cada vista `gold.v_p*` | Inicial ≤ 10 min; micro-lote ≤ 15 s; cada vista ≤ 3 s | **Inicial 392 s.** Micro-lote (~8,000 filas): transformación bronze→gold **3.7 s**, corrida completa ~35 s porque las pruebas, la huella y el `REFRESH` de P4 recorren todas las tablas (desviación aceptada: se prefiere probar la tabla completa). **Vistas:** P1 0.97 s, P2 0.66 s, P3 0.30 s, P4 0.001 s (materializada) |
| 10 | **Las 4 preguntas se responden** | Cada `gold.v_p*` devuelve filas y coincide con el cálculo en `pandas` del notebook 1 | 4/4 con datos; diferencia 0 | **4/4 con datos;** diferencia 0 en total, P1, P2 y P3 (P4 no se recalcula en el notebook) |
| 11 | **Registro de corridas suficiente** | Revisar solo `meta.run_log` y `logs/`; provocar un error (apagar PostgreSQL) | 100 % de las corridas con `RESUMEN`; el error aparece con paso y *traceback* | **Toda corrida que termina tiene `RESUMEN`.** Un proceso detenido desde fuera a mitad de silver (`docker compose stop`, corrida `43e3273d`) no alcanza a escribirlo, pero sus pasos terminados quedan en `meta.run_log` y en `logs/`. Con PostgreSQL apagado: salida 1 y `logs/pipeline.log` registra `paso=pipeline \| sin_base_de_datos \| error=OperationalError(…connection refused)` (no puede ir a `meta.run_log` porque la base es lo que falta) |
| 12 | **Pruebas automatizadas** | `pipeline-clickstream test` y `uv run pytest` | ≥ 5 pruebas de filas malas (hay 11); todas pasan con datos limpios y detectan las filas de `inject-bad` | **11/11 OK** con datos limpios; `inject-bad`: 8/8 rechazadas con su motivo; `pytest` 38/38 |

---

## 8. Consideraciones

### 8.1 Reproducibilidad (pasos desde un clon)

```bash
git clone https://github.com/Osenday/pipeline_clickstream.git
cd pipeline_clickstream
docker compose up -d                 # kafka, postgres, metabase, producer, consumer, pipeline (--loop 300)
docker compose logs -f pipeline      # primera corrida: descarga el Parquet y carga bronze → silver → gold
# Tablero: http://localhost:3000  (se crea solo; credenciales en el README y en guia.md)
# .env es opcional: todas las variables tienen valor por defecto (plantilla en guia.md §1)

# Opcional, desde el host:
uv sync
uv run pipeline-clickstream run      # una corrida
uv run pipeline-clickstream test     # pruebas de filas malas
uv run pytest
```

Requisitos: Docker Desktop, `uv`, ~3 GB libres en disco y conexión a internet en el primer arranque.

### 8.2 Limitaciones conocidas

| Limitación | Efecto | Manejo |
|---|---|---|
| Los datos son de **noviembre de 2019** | «Hoy» en P1 es el último día cargado, no la fecha real | Explícito en la vista y en el tablero (se muestra la fecha) |
| `/rows` solo alcanza **36.6 M filas (1–16 nov.)** | El flujo continuo termina cuando llega a la fila 36,599,999 | A 20 ev/s eso son ~19 días de flujo continuo, más que suficiente. El *producer* registra `fuente_agotada`. |
| **31.9 %** de los eventos sin `category_code` | Una tercera parte del tráfico no tiene categoría | Fila `sin_clasificar` en P2, fuera del cálculo de la alerta |
| **Horas en UTC** | Las horas pico pueden no coincidir con la hora local de la tienda (no publicada) | Columna `hora_utc`; ver la pregunta 2 al revisor |
| REES46 **no trae cantidad** en `purchase` | `monto_compra` = precio × 1 | Documentado en §5.3 |
| Sin **títulos** de producto | P1 identifica el producto por marca + categoría + id | Documentado |
| Vía lote y vía flujo vienen **de la misma fuente** | La «heterogeneidad» está en el protocolo y el formato (Parquet por HTTP frente a JSON paginado por Kafka), no en el origen | Ver la pregunta 1 al revisor |
| Licencia no declarada en la copia de HF | — | Se cita el origen (REES46 / Open CDP) y no se redistribuyen datos en el repo |

### 8.3 Riesgos

| Riesgo | Prob. | Impacto | Mitigación |
|---|---|---|---|
| La API de HF limita (429) o cae durante la demo | Media | Alto | *Backoff* sin perder el punto de control. La demo usa un *backlog* ya publicado en Kafka/*landing*, y hay una grabación de respaldo. |
| La imagen `python:3.14-slim` o los *wheels* de `confluent-kafka`/`pyarrow` fallan | Baja | Alto | Se verifica en la fase 1; si falla, bajar `requires-python` a 3.13. |
| La carga inicial de 3.6 M filas es lenta en la laptop | Media | Medio | `COPY` por lotes; `BATCH_MAX_ROWS` permite cargar parte del Parquet |
| Metabase no conserva el tablero en un clon limpio | Media | Medio | Exportar la definición y documentar la recreación |
| Tiempo (una persona, 2 días) | Alta | Alto | Ruta crítica y recortes en [detailed_plan.md §12](detailed_plan.md#12-cronograma-48122026) |

### 8.4 Preguntas para el revisor

1. ¿Es válido cubrir «orígenes heterogéneos, *batch* y *streaming*» con **una misma fuente por dos vías** (Parquet por HTTP + API paginada → Kafka), o se espera una segunda fuente independiente?
2. Para P3, ¿basta con reportar las horas en **UTC** (lo que documenta la fuente), o conviene convertirlas a una zona horaria supuesta?
3. ¿Es aceptable que «del día» en P1 sea el **último día cargado** (datos de 2019), en lugar de la fecha actual?
4. ¿Conviene excluir `sin_clasificar` del promedio en la alerta de P2, como se propone, o mostrarla como una categoría más?

### 8.5 Plan de trabajo

Plan compactado a la fecha real de entrega. El detalle por fase, con su definición de terminado, está en [detailed_plan.md](detailed_plan.md).

| Fecha | Actividad | Inicio | Término | Responsable |
|---|---|---|---|---|
| Vie 04/12 | RFC v2, plan detallado, `pyproject`/`uv.lock`, `.env.example`, `docker-compose.yml`, DDL de bronze, silver, gold y meta | 04/12/2026 | 04/12/2026 | Oscar Senday |
| Sáb 05/12 (mañana) | `extract_batch`, `producer`, `consumer`, `load_bronze` | 05/12/2026 | 05/12/2026 | Oscar Senday |
| Sáb 05/12 (tarde) | SQL de silver, `runner.py`, `run_log` | 05/12/2026 | 05/12/2026 | Oscar Senday |
| Sáb 05/12 (noche) | SQL de gold, vistas P1–P4, huella de idempotencia | 05/12/2026 | 05/12/2026 | Oscar Senday |
| Dom 06/12 (mañana) | 11 pruebas SQL + `pytest`, manejo de fallos, candado, servicio `--loop` | 06/12/2026 | 06/12/2026 | Oscar Senday |
| Dom 06/12 (tarde) | Metabase, notebook de validación, README, prueba desde un clon limpio, valores obtenidos en §7 | 06/12/2026 | 06/12/2026 | Oscar Senday |
| Dom 06/12 23:59 | **Entrega de los enlaces al repo y al RFC** | 06/12/2026 | 06/12/2026 | Oscar Senday |
| Lun 07/12 | Diapositivas, ensayo y grabación de respaldo de la demo | 07/12/2026 | 07/12/2026 | Oscar Senday |
| 07–08/12 | Presentación (ejecutiva 10 min · RFC 10 min · demo 5 min · preguntas 5 min) | 07/12/2026 | 08/12/2026 | Oscar Senday |
