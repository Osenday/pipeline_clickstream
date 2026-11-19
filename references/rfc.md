# RFC — Pipeline Clickstream & E-commerce

| Campo | Valor |
|---|---|
| **Autor** | Oscar Senday (individual) |
| **Estado** | Borrador para revisión |
| **Última actualización** | 19/11/2026 |
| **Stakeholder** | Gerente de E-commerce |
| **Repositorio** | [Pipeline Clickstream](https://github.com/Osenday/pipeline_clickstream) |
| **Documentos relacionados** | [Proyecto Final](Proyecto%20Final.md), [Notebook 0 — prueba FakeStoreAPI](../notebooks/0_test-fakestoreapi.ipynb) |



## 1. Objetivos

**Objetivo general:** Diseñar e implementar un *pipeline* de ingeniería de datos *end-to-end* que integre un catálogo estático de comercio electrónico con un flujo en tiempo real de interacciones de usuarios, con el fin de consolidar la información en un modelo analítico que permita al negocio identificar patrones de navegación y optimizar estrategias de conversión.

**Objetivos específicos:**
1. Definir las preguntas de negocio y las decisiones estratégicas requeridas por el _stakeholder_ sobre el comportamiento de ventas y navegación.
2. Conectar y extraer información desde orígenes de datos heterogéneos, combinando extracciones por lotes (_batch_) y en tiempo real (_streaming_).
3. Garantizar una ingesta de datos segura desde la API y los _topics_ de publicación sin pérdida de mensajes.
4. Preservar las respuestas de la API y los eventos de _streaming_ en su formato original (como JSON) dentro de una capa de almacenamiento crudo (_landing_), asegurando la capacidad de reprocesamiento histórico.
5. Ejecutar rutinas de transformación y limpieza para estandarizar tipos de datos, gestionar valores nulos y duplicados, y unificar las fuentes utilizando llaves primarias.
6. Diseñar un modelo analítico estructurado en tablas de hechos y dimensiones (modelo estrella) para optimizar el rendimiento de las consultas.
7. Implementar una lógica de carga idempotente que permita poblar el modelo analítico iterativamente sin generar registros duplicados.
8. Habilitar una capa de consumo y servicio mediante consultas SQL o un _dashboard_ que responda directamente a las necesidades del _stakeholder_.
9. Asegurar la repetibilidad y fiabilidad del proceso mediante la validación de calidad, la orquestación secuencial de los scripts y la redacción de documentación técnica en un archivo README.



## 2. No objetivos

Cosas que razonablemente podrían esperarse de un proyecto así, pero que se dejan fuera a propósito:

| # | No objetivo | Razón |
|---|---|---|
| 1 | **Latencia de segundos (procesamiento *stream* verdadero con Flink, Spark Streaming o ksqlDB).** | Las decisiones del gerente (mover presupuesto, lanzar una promoción, escalar infraestructura) se toman en horas, no en segundos. Un micro-lote cada 5 minutos responde «el top 5 del día en tiempo real» con frescura suficiente y evita operar un motor de *streaming* en 4 semanas por una sola persona. |
| 2 | **Usar `/carts` de FakeStoreAPI como fuente de compras.** | El notebook 0 mostró que solo hay 7 carritos, todos fechados en 2020 y sin relación con los eventos simulados. Mezclarlos distorsionaría las tasas de conversión. Las compras salen del simulador (`action = 'purchase'`). |
| 3 | **Guardar la historia de cambios de la dimensión producto (SCD tipo 2).** | El catálogo es prácticamente estático (20 productos). La única pregunta sensible al precio (P4) se resuelve guardando el precio del momento del evento en la tabla de hechos. La historia completa del catálogo queda de todos modos en *landing* (un *snapshot* JSON por extracción). |
| 4 | ***Exactly-once* de punta a punta en Kafka (transacciones de Kafka).** | Se usa entrega *at-least-once* (el *consumer* confirma los *offsets* después de escribir a disco) más una carga idempotente por `evento_id`. En el *data warehouse* el efecto es el mismo («exactamente una vez»), con mucha menos complejidad. |
| 5 | **Schema Registry y Avro/Protobuf.** | Hay un solo *producer* y un solo *consumer*, ambos de este repo. Basta con JSON y un campo `schema_version` en cada evento para detectar cambios. |
| 6 | **Orquestador dedicado (Airflow, Dagster, Prefect).** | El flujo es lineal (extraer → transformar → cargar → validar) y corre en una laptop. Una CLI secuencial con candado de ejecución cubre la necesidad; ver la comparación en la sección 6. |
| 7 | **Despliegue en la nube, alta disponibilidad, Kafka con varios *brokers* o réplicas.** | El entregable es un sistema reproducible en local con Docker Compose. La HA no cambia ninguna respuesta de negocio y consume tiempo que no hay. |
| 8 | **Datos reales de usuarios o información personal (PII).** | Todos los usuarios y eventos son sintéticos (`Faker`). No hay riesgo legal ni necesidad de anonimizar. |
| 9 | **Modelos predictivos (recomendaciones, pronóstico de tráfico, *churn*).** | Las cuatro preguntas son descriptivas. El modelo estrella deja la puerta abierta, pero el modelado estadístico queda fuera de alcance. |
| 10 | **Atribución de marketing (campañas, UTM, canales).** | Los eventos no traen campaña ni canal de origen; agregarlo sería inventar una fuente más sin pregunta que la respalde. |
| 11 | **Control de acceso fino y múltiples *stakeholders* en el tablero.** | Hay un único usuario (el gerente). Solo se crea un usuario de base de datos de solo lectura para Metabase. |

## 3. Contexto (Background)

### 3.1 El problema

- **Quién:** el **Gerente de E-commerce**, responsable del presupuesto de marketing, de precios y promociones, y de pedir capacidad de infraestructura.
- **Qué decisión quiere tomar:**
  1. **Reasignar presupuesto de marketing** hacia los productos y categorías que están en tendencia *hoy*.
  2. **Ajustar precios o lanzar promociones** en categorías con muchas vistas y pocas compras (alto abandono).
  3. **Dimensionar la infraestructura web** para las horas pico de tráfico.
  4. **Entender la sensibilidad al precio:** si lo que se compra es sistemáticamente más barato que lo que solo se mira.
- **Por qué hoy no puede:** la información de navegación (clics, vistas, carritos) y la del catálogo (precio, categoría) viven en sistemas separados y nadie las cruza. No existe un lugar donde se vea, con pocos minutos de retraso, qué se mira, qué se compra y a qué hora. El gerente decide con intuición o con reportes estáticos que llegan tarde, lo que se traduce en ventas perdidas por abandono y en presupuesto gastado en productos que no convierten.

### 3.2 Referencias

| Referencia | Qué es | Dónde se encuentra | Qué decisión ayuda a tomar o justificar |
|---|---|---|---|
| **Kimball & Ross, *The Data Warehouse Toolkit*, 3.ª ed., cap. 1–3 y cap. 15 «Electronic Commerce»** | Libro de referencia de modelado dimensional; el cap. 15 modela *clickstream* (sesión, página, evento). | Wiley, 2013. | Justifica el **modelo estrella** con hecho al **grano de evento atómico**, el uso de `sesion_id` como **dimensión degenerada** y guardar el **precio en el hecho** (medida en el momento de la transacción) en vez de depender de la dimensión. |
| **Kimball Group — *Dimensional Modeling Techniques* (SCD tipos 0–7)** | Catálogo oficial de técnicas de cambio lento en dimensiones. | <https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/> | Sustenta elegir **SCD tipo 1** (sobrescribir) para `dim_producto` y `dim_usuario` (sección 5.3). |
| **Reis & Housley, *Fundamentals of Data Engineering*, cap. 7 (Ingestion) y cap. 8 (Queries, Modeling and Transformation)** | Libro sobre el ciclo de vida de la ingeniería de datos. | O'Reilly, 2022. | Justifica separar **landing inmutable** de la capa modelada (para reprocesar), elegir **micro-lotes** frente a *streaming* puro según la necesidad real de latencia, y el patrón *at-least-once* + idempotencia. |
| **Kleppmann, *Designing Data-Intensive Applications*, cap. 11 «Stream Processing»** | Fundamentos de *logs* de mensajes, *offsets* y semánticas de entrega. | O'Reilly, 2017. | Justifica usar Kafka como **buffer durable** (los mensajes se retienen si el *consumer* cae) y confirmar *offsets* **después** de persistir. |
| **Documentación de Apache Kafka — *Message Delivery Semantics* y configuración del *producer*** | Explica *at-most/at-least/exactly-once*, `acks`, `enable.idempotence`. | <https://kafka.apache.org/documentation/#semantics> | Configuración del *producer* (`acks=all`, `enable.idempotence=true`) y del *consumer* (`enable.auto.commit=false`) para cumplir el objetivo 3 (sin pérdida de mensajes). |
| **confluent-kafka-python** | Cliente oficial de Kafka para Python (librería ya instalada). | <https://docs.confluent.io/kafka-clients/python/current/overview.html> | API de `Producer.produce` con *delivery callback* (para contar entregados/fallidos en el log) y `Consumer.commit(asynchronous=False)`. |
| **Imagen oficial `apache/kafka` (modo KRaft)** | Kafka sin Zookeeper en un solo contenedor. | <https://hub.docker.com/r/apache/kafka> | Decide **KRaft en lugar de Zookeeper**: un contenedor menos que operar en local. |
| **PostgreSQL — `INSERT ... ON CONFLICT`** | Sintaxis de *upsert* nativa. | <https://www.postgresql.org/docs/current/sql-insert.html#SQL-ON-CONFLICT> | Base de la **carga idempotente** (objetivo 7): `DO NOTHING` para hechos y `DO UPDATE` para dimensiones. |
| **FakeStoreAPI — documentación** | API REST pública con productos, carritos y usuarios. | <https://fakestoreapi.com/docs> | Confirma que no hay autenticación ni paginación y que `GET /products` devuelve el catálogo completo, por lo que basta **una extracción completa por corrida**. |
| **Esquema de eventos de Google Analytics 4 (export a BigQuery)** | Formato estándar de la industria para eventos web: `event_name`, `user_pseudo_id`, `event_timestamp`, `ga_session_id`. | <https://support.google.com/analytics/answer/7029846> | Justifica la **estructura del evento simulado** (usuario, sesión, acción, *timestamp* en milisegundos) para que el diseño se parezca a uno real. |
| **Documentación de Metabase** | Herramienta de BI *open source* que se despliega como contenedor. | <https://www.metabase.com/docs/latest/> | Elegida para la entrega: conexión directa a PostgreSQL, preguntas en SQL nativo y *auto-refresh* del tablero, sin programar *frontend*. |
| **Python `logging` — `TimedRotatingFileHandler`** | Módulo estándar de logs con rotación diaria. | <https://docs.python.org/3/library/logging.handlers.html> | Diseño de la **observabilidad** (sección 5.6) sin depender de servicios externos. |
| **Notebook propio `0_test-fakestoreapi.ipynb`** | Exploración de la API (endpoints, parámetros, esquema de `/carts`). | [notebooks/0_test-fakestoreapi.ipynb](../notebooks/0_test-fakestoreapi.ipynb) | Evidencia para el no objetivo 2 (no usar `/carts`), para la función `get_json` que se reutilizará en la extracción y para el sobre (*envelope*) con `fetched_at`. |

### 3.3 Estado actual

**Ya existe:**
- Repositorio con estructura base (`src/`, `notebooks/`, `references/`, `data/` ignorada en git), gestionado con `uv` y Python 3.14.
- Dependencias instaladas: `requests`, `Faker`, `confluent-kafka`, `pandas`, `SQLAlchemy`, `psycopg2-binary` (`ipykernel` en dev).
- Documentación inicial (README y documento de proyecto) y el diagrama conceptual del flujo ([flowchart.png](flowchart.png)).

**Ya se probó:**
- **Conexión a FakeStoreAPI** (notebook 0): `GET /carts` responde `200`, `application/json`, sin autenticación, con esquema estable `id, userId, date, products[], __v`. Se probaron los parámetros `limit`, `sort`, `startdate/enddate`, `/carts/user/{id}` y `/carts/{id}`. Se validó la conversión de `date` a `datetime` UTC y el aplanado del campo anidado `products` con `explode` + `json_normalize`.
- **Medición de `GET /products` (19/11/2026):** 20 productos, 10,640 bytes, 4 categorías (`electronics` 6, `women's clothing` 6, `men's clothing` 4, `jewelery` 4), precios de 7.95 a 999.99. Latencia: ~2.7 s en la primera petición (conexión TLS en frío) y 0.49–0.54 s en las siguientes. Campos: `id, title, price, description, category, image, rating{rate,count}`.
- `GET /users` devuelve 10 usuarios; insuficiente para simular tráfico, por eso los usuarios se generan con `Faker` (sección 5.1).

**Todavía no existe:**
- `docker-compose.yml` (Kafka, PostgreSQL, Metabase).
- *Producer* (simulador) y *consumer* de Kafka.
- Scripts de extracción, transformación, carga y validación; DDL del modelo estrella.
- Logs, pruebas automatizadas y tablero en Metabase.
- `python-dotenv` aparece en la lista de herramientas pero aún no está en `pyproject.toml` (pendiente `uv add python-dotenv`).

## 4. Panorama (Overview)

![Flujo conceptual de datos — Clickstream E-commerce](../images/flowchart.png)

El sistema tiene **cinco piezas** que se ejecutan en una laptop: tres servicios de infraestructura en Docker Compose (Kafka en modo KRaft, PostgreSQL y Metabase) y procesos Python gestionados con `uv`.

Los datos nacen en **dos fuentes**. La primera es el **catálogo** de FakeStoreAPI, que se descarga completo por lotes (al iniciar el *pipeline* y luego una vez al día) y se guarda intacto como JSON en la capa cruda (`data/raw/`). La segunda es el **simulador de navegación**: un *producer* de Kafka que lee ese catálogo, inventa usuarios con `Faker` y publica eventos (`view`, `add_to_cart`, `purchase`) en el *topic* `eventos_navegacion`. Kafka actúa como amortiguador: si el resto del sistema se detiene, los mensajes se retienen. Un **consumer** permanente lee el *topic* y escribe los mensajes tal cual en archivos JSON Lines dentro de la capa cruda, y solo entonces confirma el *offset*, de modo que ningún clic se pierde.

Cada 5 minutos, un **orquestador secuencial** (`pipeline-clickstream run`) toma los archivos crudos que aún no ha procesado, los **limpia y valida** con `pandas` (tipos, nulos, duplicados, integridad con el catálogo), aparta los registros inválidos en una carpeta de cuarentena y **carga** el resultado en un **modelo estrella** en PostgreSQL (`dim_producto`, `dim_usuario`, `dim_tiempo`, `fact_interacciones`) con *upserts* idempotentes en una sola transacción. Al final corre **validaciones de calidad** y escribe un resumen en `logs/`.

La **entrega** es un tablero de **Metabase** conectado a PostgreSQL con un usuario de solo lectura. Lee vistas SQL en el esquema `mart`, una por pregunta de negocio, y se refresca solo cada minuto.

```mermaid
flowchart LR
    subgraph Fuentes
        API[FakeStoreAPI<br/>GET /products]
        SIM[Simulador<br/>producer.py + Faker]
    end
    subgraph Ingesta
        EXT[extract_catalog.py<br/>batch diario]
        K[(Kafka KRaft<br/>topic eventos_navegacion)]
        CON[consumer.py<br/>continuo]
    end
    RAW[(data/raw<br/>JSON / JSONL inmutable)]
    subgraph "Transformación (cada 5 min)"
        TR[transform.py<br/>pandas]
        Q[(data/interim/quarantine)]
    end
    subgraph "PostgreSQL"
        DW[(dw: modelo estrella)]
        MART[(mart: vistas por pregunta)]
    end
    MB[Metabase<br/>Dashboard gerente]

    API --> EXT --> RAW
    RAW -. ids de productos .-> SIM
    SIM --> K --> CON --> RAW
    RAW --> TR
    TR -- rechazados --> Q
    TR -- load.py upsert --> DW --> MART --> MB
```

## 5. Diseño detallado

### 5.1 Fuentes de datos

| Fuente | Qué es | Formato | Cómo se obtiene | Frecuencia de datos nuevos | Volumen |
|---|---|---|---|---|---|
| **FakeStoreAPI `/products`** (batch) | API REST pública que simula el catálogo de una tienda: título, precio, categoría, descripción, imagen y *rating*. | JSON (arreglo de objetos). | `GET https://fakestoreapi.com/products` con `requests` (sesión, *timeout* 15 s, 3 reintentos con *backoff*). Sin autenticación. | Al inicio del *pipeline* y luego una vez al día. El catálogo casi no cambia. | 20 productos, ~10.6 KB por extracción (medido). ~4 MB al año de *snapshots*. |
| **Simulador de navegación** (*streaming*) | *Producer* Python (`confluent-kafka` + `Faker`) que genera sesiones de usuarios sobre los productos del catálogo. | Un mensaje JSON por evento en el *topic* `eventos_navegacion` (3 particiones, retención 7 días). Llave del mensaje: `user_id`. | `consumer.py` suscrito al *topic* (`localhost:9092`, red de Docker). | Continua: 1 evento cada 0.2–2 s (configurable con `EVENTS_PER_SECOND`). Modo `--backfill-days N` para generar días pasados con horario realista. | ~300 B por evento. A 1 ev/s ≈ 86,000 eventos/día ≈ 26 MB/día; en prueba de estrés (50 ev/s) ≈ 4.3 M eventos/día ≈ 1.3 GB/día. |
| **Padrón de usuarios sintéticos** (*batch*, derivado del simulador) | Lista fija de usuarios generada con `Faker` y semilla fija (`Faker.seed(42)`), para que los mismos `user_id` siempre tengan los mismos atributos. | JSON. | El *producer* la escribe en `data/raw/usuarios/` al arrancar. | Una vez por arranque del simulador (idéntica si no cambia la semilla). | 500 usuarios, ~80 KB. |

**Esquema del evento** (versión 1):

```json
{
  "schema_version": 1,
  "event_id": "4b1c6f2e-8d0a-4c55-9a43-2f0f3f7b9a10",
  "session_id": "a7e2...-uuid4",
  "user_id": 137,
  "product_id": 9,
  "action": "add_to_cart",
  "quantity": 1,
  "device": "mobile",
  "event_ts": "2026-11-19T17:03:22.481Z"
}
```

**Comportamiento del simulador** (para que las preguntas tengan respuestas interesantes):
- Cada usuario abre una **sesión** y ve de 1 a 6 productos; tras una vista, `add_to_cart` con probabilidad base 25 % y, tras el carrito, `purchase` con 40 %. Las probabilidades varían por categoría (p. ej. `electronics` tiene muchas vistas y baja conversión) y bajan con el precio.
- En modo *backfill* las horas se sortean con pesos (picos 12–14 h y 19–22 h hora de Ciudad de México) para que P3 no salga plana.
- Inyecta errores a propósito para probar la limpieza: ~2 % **doble clic** (mismo usuario, producto, acción y milisegundo, distinto `event_id`), ~1 % `product_id` inexistente (p. ej. 999) y ~0.5 % campos obligatorios nulos.

### 5.2 Preguntas de negocio y cómo se responde cada una

Todas las consultas usan el esquema `dw` y se publican como vistas en `mart`. `dim_tiempo` está en hora de **America/Mexico_City** (la hora con la que piensa el gerente); `ts_evento` se guarda en UTC. Los renglones de ejemplo son **ilustrativos** (títulos y precios reales del catálogo, conteos inventados).

#### P1. ¿Cuáles son los 5 productos más visualizados del día, y de qué categoría son?

- **Tablas y campos:** `fact_interacciones.es_vista`, `dim_producto.titulo`, `dim_producto.categoria`, `dim_tiempo.fecha`.
- **Decisión que apoya:** a qué productos mover presupuesto de marketing hoy.

```sql
CREATE OR REPLACE VIEW mart.v_p1_top5_vistos_hoy AS
SELECT p.producto_id, p.titulo, p.categoria, SUM(f.es_vista) AS vistas
FROM dw.fact_interacciones f
JOIN dw.dim_producto p ON p.producto_key = f.producto_key
JOIN dw.dim_tiempo   t ON t.tiempo_key   = f.tiempo_key
WHERE t.fecha = (now() AT TIME ZONE 'America/Mexico_City')::date
GROUP BY p.producto_id, p.titulo, p.categoria
ORDER BY vistas DESC
LIMIT 5;
```

| producto_id | titulo | categoria | vistas |
|---|---|---|---|
| 14 | Samsung 49-Inch CHG90 144Hz Curved Gaming Monitor | electronics | 1,284 |
| 13 | Acer SB220Q bi 21.5 inches Full HD | electronics | 1,102 |
| 5 | John Hardy Women's Legends Naga Gold & Silver | jewelery | 987 |
| 1 | Fjallraven - Foldsack No. 1 Backpack | men's clothing | 940 |
| 17 | Rain Jacket Women Windbreaker Striped Climbing | women's clothing | 911 |

#### P2. ¿Qué categorías tienen muchas vistas pero baja tasa de «agregar al carrito» o «compra»?

- **Tablas y campos:** `fact_interacciones.es_vista`, `es_carrito`, `es_compra`; `dim_producto.categoria`; `dim_tiempo.fecha` (filtro de periodo en el tablero).
- **Regla de alerta:** vistas por encima del promedio de categorías **y** tasa de compra por debajo del promedio.
- **Decisión que apoya:** dónde lanzar promociones o revisar precios.

```sql
CREATE OR REPLACE VIEW mart.v_p2_embudo_categoria AS
WITH c AS (
  SELECT p.categoria,
         SUM(f.es_vista)   AS vistas,
         SUM(f.es_carrito) AS carritos,
         SUM(f.es_compra)  AS compras
  FROM dw.fact_interacciones f
  JOIN dw.dim_producto p ON p.producto_key = f.producto_key
  GROUP BY p.categoria
)
SELECT categoria, vistas, carritos, compras,
       ROUND(carritos::numeric / NULLIF(vistas,0), 3) AS tasa_carrito,
       ROUND(compras::numeric  / NULLIF(vistas,0), 3) AS tasa_compra,
       (vistas > AVG(vistas) OVER ()
        AND compras::numeric / NULLIF(vistas,0)
            < AVG(compras::numeric / NULLIF(vistas,0)) OVER ()) AS alerta_abandono
FROM c
ORDER BY tasa_compra;
```

| categoria | vistas | carritos | compras | tasa_carrito | tasa_compra | alerta_abandono |
|---|---|---|---|---|---|---|
| electronics | 18,420 | 2,580 | 552 | 0.140 | 0.030 | true |
| jewelery | 9,870 | 1,777 | 612 | 0.180 | 0.062 | false |
| women's clothing | 15,300 | 3,825 | 1,530 | 0.250 | 0.100 | false |
| men's clothing | 10,050 | 2,814 | 1,206 | 0.280 | 0.120 | false |

#### P3. ¿Cuáles son las horas pico de interacción?

- **Tablas y campos:** `fact_interacciones` (conteo de filas), `dim_tiempo.hora`, `dim_tiempo.fecha`.
- **Medida:** interacciones promedio por día en cada hora, para que no pese más una hora solo porque hubo más días con datos.
- **Decisión que apoya:** cuándo escalar infraestructura y programar campañas.

```sql
CREATE OR REPLACE VIEW mart.v_p3_horas_pico AS
SELECT t.hora,
       COUNT(*)                                   AS interacciones,
       COUNT(DISTINCT t.fecha)                    AS dias,
       ROUND(COUNT(*)::numeric / COUNT(DISTINCT t.fecha), 1) AS promedio_por_dia
FROM dw.fact_interacciones f
JOIN dw.dim_tiempo t ON t.tiempo_key = f.tiempo_key
GROUP BY t.hora
ORDER BY promedio_por_dia DESC;
```

| hora | interacciones | dias | promedio_por_dia |
|---|---|---|---|
| 20 | 61,320 | 7 | 8,760.0 |
| 13 | 58,940 | 7 | 8,420.0 |
| 21 | 55,230 | 7 | 7,890.0 |
| … | … | … | … |
| 4 | 4,410 | 7 | 630.0 |

#### P4. ¿Precio promedio de lo que se compra vs. lo que solo se visualiza y se abandona?

- **Tablas y campos:** `fact_interacciones.sesion_id`, `producto_key`, `es_vista`, `es_compra`, `precio_unitario` (precio *en el momento del evento*), `ts_evento`.
- **Definición operativa:** la unidad es el par (sesión, producto). **Comprado** = el par tiene al menos un `purchase`. **Visto y abandonado** = tiene `view` y ningún `purchase` (incluye los que llegaron al carrito y no compraron). Solo se cuentan **sesiones cerradas** (sin eventos en los últimos 30 minutos), para no marcar como abandono una sesión que sigue activa.
- **Decisión que apoya:** si hay barrera de precio (justifica descuentos o meses sin intereses en productos caros).

```sql
CREATE OR REPLACE VIEW mart.v_p4_precio_compra_vs_abandono AS
WITH sesiones_cerradas AS (
  SELECT sesion_id FROM dw.fact_interacciones
  GROUP BY sesion_id
  HAVING MAX(ts_evento) < now() - interval '30 minutes'
), pares AS (
  SELECT f.sesion_id, f.producto_key,
         MAX(f.es_vista)  AS vio,
         MAX(f.es_compra) AS compro,
         AVG(f.precio_unitario) AS precio
  FROM dw.fact_interacciones f
  JOIN sesiones_cerradas s USING (sesion_id)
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

| grupo | pares_sesion_producto | precio_promedio | precio_mediana |
|---|---|---|---|
| comprado | 3,900 | 74.35 | 39.99 |
| visto y abandonado | 48,120 | 186.20 | 64.00 |

> Se agrega la mediana porque el catálogo tiene precios muy sesgados (7.95 a 999.99); el promedio solo se movería mucho por dos o tres productos.

### 5.3 Modelo de datos

Esquemas en PostgreSQL: `dw` (modelo estrella), `mart` (vistas de consumo), `meta` (control del *pipeline*).

```mermaid
erDiagram
    DIM_PRODUCTO ||--o{ FACT_INTERACCIONES : producto_key
    DIM_USUARIO  ||--o{ FACT_INTERACCIONES : usuario_key
    DIM_TIEMPO   ||--o{ FACT_INTERACCIONES : tiempo_key
    FACT_INTERACCIONES {
        bigint interaccion_key PK
        uuid evento_id UK
        int producto_key FK
        int usuario_key FK
        int tiempo_key FK
        uuid sesion_id
        timestamptz ts_evento
        varchar accion
        smallint es_vista
        smallint es_carrito
        smallint es_compra
        int cantidad
        numeric precio_unitario
        numeric monto_venta
        varchar dispositivo
        text archivo_origen
        timestamptz cargado_en
    }
    DIM_PRODUCTO {
        int producto_key PK
        int producto_id UK
        text titulo
        varchar categoria
        numeric precio_actual
        numeric rating_promedio
        int rating_conteo
        text imagen_url
        char hash_atributos
        timestamptz creado_en
        timestamptz actualizado_en
    }
    DIM_USUARIO {
        int usuario_key PK
        int usuario_id UK
        varchar username
        varchar pais
        varchar ciudad
        varchar segmento
        date fecha_registro
        char hash_atributos
        timestamptz actualizado_en
    }
    DIM_TIEMPO {
        int tiempo_key PK
        date fecha
        smallint anio
        smallint mes
        smallint dia
        smallint hora
        smallint dia_semana
        varchar nombre_dia
        boolean es_fin_semana
    }
```

#### Tabla de hechos: `dw.fact_interacciones`

- **Grano:** **una fila por evento de navegación** (un clic: vista, agregar al carrito o compra), identificado por `evento_id`. Es el grano más fino posible; cualquier agregado (por día, categoría, sesión) se obtiene sumando.
- **Llaves:** `interaccion_key` (sustituta, `BIGSERIAL`), `evento_id` (natural, `UNIQUE`, garantiza idempotencia), FKs a las tres dimensiones.
- **Dimensiones degeneradas:** `sesion_id`, `accion`, `dispositivo` (atributos del evento sin tabla propia).
- **Medidas:**

| Medida | Tipo | Aditividad | Definición |
|---|---|---|---|
| `es_vista` | 0/1 | Aditiva | 1 si `accion = 'view'` |
| `es_carrito` | 0/1 | Aditiva | 1 si `accion = 'add_to_cart'` |
| `es_compra` | 0/1 | Aditiva | 1 si `accion = 'purchase'` |
| `cantidad` | entero | Aditiva | Unidades del evento (1 para vistas) |
| `precio_unitario` | numeric(10,2) | No aditiva (promediable) | Precio del producto **en el momento del evento** (tomado del *snapshot* de catálogo vigente) |
| `monto_venta` | numeric(12,2) | Aditiva | `cantidad × precio_unitario` si es compra, 0 si no |

- **Linaje:** `archivo_origen` (archivo de *landing* del que salió la fila) y `cargado_en`.
- **Índices:** `(tiempo_key)`, `(producto_key)`, `(sesion_id)`.

#### Dimensiones

| Dimensión | Llave natural | Columnas | Fuente | Política ante cambios |
|---|---|---|---|---|
| `dw.dim_producto` | `producto_id` (id de la API) | `titulo`, `categoria`, `precio_actual`, `rating_promedio`, `rating_conteo`, `imagen_url`, `hash_atributos`, `creado_en`, `actualizado_en` | Último *snapshot* de `/products` | **SCD tipo 1 (se sobrescribe).** Si cambia el precio o el título, se actualiza la fila y `actualizado_en`. |
| `dw.dim_usuario` | `usuario_id` | `username`, `pais`, `ciudad`, `segmento` (`nuevo`/`recurrente`), `fecha_registro`, `hash_atributos`, `actualizado_en` | Padrón de usuarios sintéticos | **SCD tipo 1 (se sobrescribe).** |
| `dw.dim_tiempo` | `tiempo_key = YYYYMMDDHH` | `fecha`, `anio`, `mes`, `dia`, `hora`, `dia_semana`, `nombre_dia`, `es_fin_semana` | Generada en el DDL con `generate_series` (2025-01-01 a 2027-12-31, ~26,300 filas) | **Estática (tipo 0)**: no cambia nunca. |

**¿Por qué sobrescribir y no guardar historia?**
- Ninguna pregunta pide «cómo era la categoría o el título antes». La única que depende de un valor que puede cambiar (el precio, P4) usa `precio_unitario` del **hecho**, que queda congelado al momento del evento. Así P4 es correcta aunque el precio del catálogo cambie mañana.
- La historia completa del catálogo **no se pierde**: cada extracción queda como *snapshot* en `data/raw/catalogo/`. Si en el futuro hiciera falta SCD tipo 2, se reconstruye reprocesando *landing*.
- El `hash_atributos` (SHA-256 de las columnas descriptivas) evita actualizar filas que no cambiaron, para que `actualizado_en` signifique un cambio real.

**Miembros tardíos:** si llega un evento de un `product_id` que aún no está en el catálogo, no se inventa una fila «desconocida»: el evento va a cuarentena con motivo `producto_inexistente`. Al reprocesar la cuarentena después de la siguiente extracción, se recupera si el producto ya existe.

#### Tablas de control: esquema `meta`

| Tabla | Propósito |
|---|---|
| `meta.archivos_procesados(archivo PK, sha256, filas, run_id, procesado_en)` | Qué archivos de *landing* ya se cargaron. Se escribe en la **misma transacción** que los hechos. |
| `meta.corridas(run_id PK, inicio, fin, estado, filas_leidas, filas_cargadas, filas_rechazadas, error)` | Historial de corridas (complementa el log; útil para Metabase). |

### 5.4 Cada etapa del flujo

#### 5.4.1 Ingesta *batch* — `extract_catalog.py`

| Aspecto | Decisión |
|---|---|
| **Qué hace** | `GET /products`, valida (status 200, `Content-Type` JSON, lista no vacía, llaves `id, title, price, category` presentes, `id` único) y guarda la respuesta **intacta** dentro de un sobre con metadatos: `{"fetched_at", "url", "status", "data": [...]}` en `data/raw/catalogo/fecha=YYYY-MM-DD/products_<timestamp>.json`. |
| **Herramienta** | `requests.Session` + `urllib3.Retry` (3 reintentos, *backoff* 2/4/8 s en 429/5xx), *timeout* 15 s. Reutiliza `get_json` del notebook 0. |
| **Cada cuánto corre** | En la primera corrida del orquestador y luego si el último *snapshot* tiene más de 24 h (o con `--force-catalog`). |
| **Si falla a la mitad** | Se escribe primero a `*.tmp` y se renombra con `os.replace` (atómico): nunca queda un archivo a medias. Si la API no responde tras los reintentos o la validación falla, se registra `ERROR` y el *pipeline* **continúa con el último *snapshot* válido** (el catálogo es estático); solo aborta si no existe ninguno. |
| **Si se corre dos veces** | Genera un segundo *snapshot* con otro *timestamp* (es historia, no duplicado). La carga a `dim_producto` es un *upsert* por `producto_id` con comparación de hash, así que el resultado en la base es idéntico. |

#### 5.4.2 Generación — `producer.py` (simulador)

| Aspecto | Decisión |
|---|---|
| **Qué hace** | Lee el último *snapshot* del catálogo (ids, categoría y precio), escribe el padrón de usuarios en `data/raw/usuarios/`, y publica eventos de sesión según la sección 5.1. |
| **Herramienta** | `confluent-kafka` `Producer` con `acks=all`, `enable.idempotence=true`, `linger.ms=50`, `compression.type=lz4`; llave = `user_id` (orden garantizado por usuario dentro de una partición). `Faker` con semilla fija. |
| **Cada cuánto corre** | Proceso continuo (`uv run producer`), o por lotes con `--backfill-days N`. |
| **Si falla a la mitad** | Los mensajes no confirmados se reintentan dentro del cliente; los que fallan definitivamente se cuentan en el *delivery callback* y se registran. Al detenerse con Ctrl+C hace `flush()` antes de salir. |
| **Si se corre dos veces** | Genera eventos nuevos (con `event_id` nuevos): es una fuente, no un paso idempotente. En modo *backfill* con `--seed` fija, los `event_id` se derivan de la semilla (`uuid5`) y una segunda ejecución produce los mismos ids, que la carga descarta. |

#### 5.4.3 Ingesta *streaming* — `consumer.py`

| Aspecto | Decisión |
|---|---|
| **Qué hace** | Lee `eventos_navegacion` y escribe el **valor original de cada mensaje, sin modificar**, una línea por mensaje (JSON Lines) en `data/raw/eventos/fecha=YYYY-MM-DD/eventos_p<particion>_o<offset_ini>-<offset_fin>.jsonl`. Los metadatos de Kafka (partición, *offset*, *timestamp* del *broker*) se escriben en un archivo hermano `.meta.json`. |
| **Herramienta** | `confluent-kafka` `Consumer`, `group.id=landing-writer`, `enable.auto.commit=false`, `auto.offset.reset=earliest`. |
| **Cada cuánto corre** | Continuo. Vacía el *buffer* a disco cada **1,000 mensajes o 60 segundos**, lo que ocurra primero. |
| **Si falla a la mitad** | Orden estricto: escribir `*.tmp` → `fsync` → `os.replace` → `consumer.commit(asynchronous=False)`. Si muere antes de confirmar, Kafka vuelve a entregar desde el último *offset* confirmado: el archivo se regenera **con el mismo nombre** (mismo rango de *offsets*) y lo reemplaza. Mientras el *consumer* está caído, Kafka retiene los mensajes 7 días. Resultado: *at-least-once* sin pérdida. |
| **Si se corre dos veces** | Dos instancias en el mismo `group.id` se reparten las particiones (no duplican). Si se reinicia, continúa desde el *offset* confirmado. |

```python
# Pseudocódigo del consumer
buffer = defaultdict(list)                       # partición -> [mensajes]
while running:
    msg = consumer.poll(1.0)
    if msg and not msg.error():
        buffer[msg.partition()].append(msg)
    if total(buffer) >= 1000 or segundos_desde_flush() >= 60:
        for part, msgs in buffer.items():
            path = landing_path(part, msgs[0].offset(), msgs[-1].offset())
            write_atomic(path, (m.value() for m in msgs))   # bytes originales
            write_atomic(path.with_suffix(".meta.json"), kafka_meta(msgs))
        consumer.commit(asynchronous=False)       # solo después de persistir
        log.info("flush", archivos=len(buffer), mensajes=total(buffer))
        buffer.clear(); gc.collect()
```

#### 5.4.4 Transformación — `transform.py`

| Aspecto | Decisión |
|---|---|
| **Qué hace** | 1) Lista archivos de `data/raw/eventos/` que **no** están en `meta.archivos_procesados`. 2) Parsea cada línea (líneas que no son JSON válido → cuarentena `json_invalido`). 3) **Tipado:** `event_ts` → `datetime64[UTC]`, ids a enteros, `event_id`/`session_id` a UUID. 4) **Nulos:** obligatorios (`event_id`, `user_id`, `product_id`, `action`, `event_ts`) nulos → cuarentena `campo_nulo`; `quantity` nulo → 1; `device` nulo → `'desconocido'`. 5) **Valores válidos:** `action` en minúsculas y sin espacios, debe estar en {`view`, `add_to_cart`, `purchase`}; `quantity` ≥ 1. 6) **Deduplicación** en dos niveles: por `event_id` (reentrega de Kafka) y por (`user_id`, `product_id`, `action`, `event_ts`) con distinto `event_id` (**doble clic accidental**, se conserva el primero). 7) **Integridad referencial:** `product_id` debe existir en el último *snapshot* y `user_id` en el padrón; si no → cuarentena. 8) **Enriquecimiento:** `precio_unitario` del *snapshot* vigente, `tiempo_key` en hora de Ciudad de México, banderas `es_*` y `monto_venta`. También prepara los DataFrames de `dim_producto` y `dim_usuario`. |
| **Herramienta** | `pandas`, `json`, `os`, `gc`. Lee en bloques de 50 archivos (≈50,000 eventos) y libera memoria con `del` + `gc.collect()` entre bloques. |
| **Cada cuánto corre** | Cada 5 minutos, invocado por el orquestador (o a mano con `uv run pipeline-clickstream transform`). |
| **Si falla a la mitad** | No escribe nada en la base; solo produce DataFrames en memoria y archivos de cuarentena con nombre determinista (`<archivo_origen>.rejected.jsonl`). Al fallar, ningún archivo se marca como procesado: la siguiente corrida lo repite. |
| **Si se corre dos veces** | Es una función pura de (archivos de *landing*, *snapshot*): con la misma entrada produce la misma salida; la cuarentena se sobrescribe con el mismo contenido. |

#### 5.4.5 Carga — `load.py`

| Aspecto | Decisión |
|---|---|
| **Qué hace** | En **una sola transacción**: 1) *upsert* de `dim_producto` y `dim_usuario`; 2) copia los hechos a una tabla temporal `stg_interacciones` (`COPY` vía `psycopg2`); 3) inserta en `fact_interacciones` resolviendo llaves sustitutas con *join* a las dimensiones; 4) registra los archivos en `meta.archivos_procesados`; 5) actualiza `meta.corridas`. |
| **Herramienta** | `SQLAlchemy` 2 (`engine.begin()`) + `psycopg2-binary`. Credenciales en `.env` (`python-dotenv`). |
| **Cada cuánto corre** | Inmediatamente después de `transform` en cada corrida (cada 5 min). |
| **Si falla a la mitad** | `ROLLBACK` completo: ni dimensiones, ni hechos, ni registro de archivos. La base queda como antes y los archivos siguen pendientes. |
| **Si se corre dos veces** | Los archivos ya registrados se omiten. Aun forzando el reproceso (`--reprocess`), `ON CONFLICT (evento_id) DO NOTHING` evita duplicar hechos y el *upsert* deja las dimensiones iguales. |

```sql
-- Dimensión producto (SCD1): solo actualiza si cambió algo
INSERT INTO dw.dim_producto AS d (producto_id, titulo, categoria, precio_actual,
                                  rating_promedio, rating_conteo, imagen_url, hash_atributos)
SELECT ... FROM stg_productos
ON CONFLICT (producto_id) DO UPDATE
SET titulo = EXCLUDED.titulo, categoria = EXCLUDED.categoria,
    precio_actual = EXCLUDED.precio_actual, ..., hash_atributos = EXCLUDED.hash_atributos,
    actualizado_en = now()
WHERE d.hash_atributos IS DISTINCT FROM EXCLUDED.hash_atributos;

-- Hechos: idempotente por evento_id
INSERT INTO dw.fact_interacciones (evento_id, producto_key, usuario_key, tiempo_key, sesion_id,
       ts_evento, accion, es_vista, es_carrito, es_compra, cantidad,
       precio_unitario, monto_venta, dispositivo, archivo_origen)
SELECT s.evento_id, p.producto_key, u.usuario_key, s.tiempo_key, s.sesion_id, s.ts_evento, ...
FROM stg_interacciones s
JOIN dw.dim_producto p ON p.producto_id = s.producto_id
JOIN dw.dim_usuario  u ON u.usuario_id  = s.usuario_id
ON CONFLICT (evento_id) DO NOTHING;
```

#### 5.4.6 Validación de calidad — `validate.py`

Corre al final de cada corrida, sobre lo que se acaba de cargar. Si una regla **bloqueante** falla, la corrida termina con código de salida 1 y estado `FALLO_CALIDAD` en el log.

| Regla | Tipo |
|---|---|
| Conciliación: `leidas = cargadas + ya_existentes + duplicadas + rechazadas` | Bloqueante |
| 0 hechos con FK nula; 0 `evento_id` duplicados en `fact_interacciones` | Bloqueante |
| `dim_producto` tiene ≥ 1 fila y el mismo número de productos que el último *snapshot* | Bloqueante |
| % rechazados de la corrida ≤ 5 % | Advertencia |
| `max(ts_evento)` con menos de 10 min de antigüedad (frescura) | Advertencia |
| `es_vista + es_carrito + es_compra = 1` en cada fila | Bloqueante |

#### 5.4.7 Orquestación — `pipeline.py` (CLI `pipeline-clickstream`)

```text
pipeline-clickstream run [--loop SEGUNDOS] [--force-catalog] [--reprocess]
  └─ adquirir candado data/.pipeline.lock (si existe y el PID vive → salir sin hacer nada)
  └─ run_id = uuid4
  └─ extract_catalog   (si snapshot > 24 h o --force-catalog)
  └─ transform         (archivos pendientes)
  └─ load              (una transacción)
  └─ validate
  └─ escribir RESUMEN en log, liberar candado
  └─ si --loop: dormir y repetir
```

`producer.py` y `consumer.py` son procesos de larga duración que se lanzan aparte (`uv run producer`, `uv run consumer`); el orquestador solo depende de lo que ya está en *landing*, así que puede correr aunque el *consumer* esté detenido.

#### 5.4.8 Entrega — Metabase

| Aspecto | Decisión |
|---|---|
| **Qué hace** | Tablero «Clickstream — Gerencia» con 4 tarjetas (una por pregunta) sobre las vistas `mart.v_p1…v_p4`, más una tarjeta de salud (última corrida y frescura desde `meta.corridas`). |
| **Herramienta** | Contenedor `metabase/metabase`, conexión a PostgreSQL con el rol `metabase_ro` (solo `SELECT` sobre `mart` y `meta`). |
| **Cada cuánto corre** | *Auto-refresh* del tablero cada 1 minuto; los datos cambian cada 5 minutos. |
| **Si falla a la mitad** | Como la carga es transaccional, Metabase nunca ve una corrida a medias. Si Metabase se cae, el *pipeline* sigue cargando; al volver, muestra lo último. |
| **Si se corre dos veces** | Solo lee; no tiene efectos. |

### 5.5 Estructura del repositorio

```text
pipeline_clickstream/
├── .env.example                 # Plantilla de variables (Kafka, Postgres, tasas del simulador); se copia a .env
├── .gitignore                   # Excluye .env, .venv, data/* y logs/*
├── .python-version              # Versión de Python fijada para uv (3.14)
├── docker-compose.yml           # Servicios: kafka (KRaft), postgres, metabase; red y volúmenes
├── pyproject.toml               # Dependencias y entry points (pipeline-clickstream, producer, consumer)
├── uv.lock                      # Versiones exactas para reproducibilidad
├── README.md                    # Cómo levantar, ejecutar, validar y consultar el proyecto
├── data/                        # (ignorado en git salvo .gitkeep)
│   ├── raw/                     # Landing inmutable
│   │   ├── catalogo/            # Snapshots JSON de /products por fecha
│   │   ├── usuarios/            # Padrón de usuarios sintéticos
│   │   └── eventos/             # JSONL por partición y rango de offsets
│   ├── interim/
│   │   └── quarantine/          # Registros rechazados con su motivo
│   └── processed/               # Exportaciones puntuales (CSV) para revisión; no las usa el pipeline
├── logs/                        # Logs rotados por día de pipeline, producer y consumer
├── notebooks/
│   ├── 0_test-fakestoreapi.ipynb    # Exploración de la API (hecho)
│   └── 1_eda_eventos.ipynb          # Exploración de eventos simulados y validación de preguntas
├── references/
│   ├── Proyecto Final.md        # Propuesta original del proyecto
│   ├── documentacion.md         # Notas de la propuesta
│   ├── flowchart.png            # Diagrama conceptual del flujo
│   └── rfc.md                   # Este documento
├── sql/
│   ├── 00_schemas_roles.sql     # Esquemas dw, mart, meta y rol metabase_ro
│   ├── 01_dim_tiempo.sql        # DDL y llenado de dim_tiempo con generate_series
│   ├── 02_dims.sql              # DDL de dim_producto y dim_usuario
│   ├── 03_fact.sql              # DDL de fact_interacciones e índices
│   ├── 04_meta.sql              # DDL de archivos_procesados y corridas
│   └── 10_mart_views.sql        # Vistas v_p1 a v_p4 para Metabase
├── src/pipeline_clickstream/
│   ├── __init__.py              # Expone main() de la CLI
│   ├── config.py                # Lee .env y define rutas/constantes
│   ├── logging_setup.py         # Formato, rotación diaria y run_id en cada línea
│   ├── io_utils.py              # write_atomic, rutas de landing, sha256 de archivos
│   ├── extract_catalog.py       # Ingesta batch de FakeStoreAPI a landing
│   ├── producer.py              # Simulador de sesiones y eventos (Faker + Kafka)
│   ├── consumer.py              # Kafka → landing JSONL con commit manual
│   ├── transform.py             # Limpieza, deduplicación, integridad y enriquecimiento (pandas)
│   ├── load.py                  # Upserts a PostgreSQL en una transacción
│   ├── validate.py              # Reglas de calidad post-carga
│   └── pipeline.py              # Orquestador secuencial, candado y modo --loop
└── tests/
    ├── test_transform.py        # Nulos, doble clic, ids inexistentes, tipado
    ├── test_idempotencia.py     # Cargar el mismo archivo dos veces no cambia conteos
    └── fixtures/                # Archivos JSONL pequeños con casos borde
```

### 5.6 Observabilidad

**Dónde:** `logs/pipeline_YYYY-MM-DD.log`, `logs/consumer_YYYY-MM-DD.log`, `logs/producer_YYYY-MM-DD.log`. Rotación diaria con `TimedRotatingFileHandler`, se conservan 14 días. También se imprime a consola.

**Formato:** una línea por mensaje, campos `clave=valor` para poder filtrar con `grep`:

```text
<timestamp UTC ISO> | <NIVEL> | run_id=<uuid8> | etapa=<etapa> | <evento> | k1=v1 k2=v2 ...
```

**Qué registra cada corrida del orquestador:**

| Momento | Datos |
|---|---|
| Inicio | `run_id`, versión del código (`git rev-parse --short HEAD`), parámetros (`--loop`, `--force-catalog`), archivos pendientes. |
| `extract_catalog` | Si corrió u omitió (y por qué), URL, status HTTP, latencia, reintentos, productos recibidos, bytes, ruta del *snapshot*. |
| `transform` | Archivos leídos, filas leídas, válidas, duplicadas por `event_id`, duplicadas por doble clic, rechazadas **por motivo** (`json_invalido`, `campo_nulo`, `accion_invalida`, `producto_inexistente`, `usuario_inexistente`), memoria aproximada del DataFrame. |
| `load` | Productos/usuarios insertados y actualizados, hechos insertados, hechos ya existentes (conflicto), duración de la transacción. |
| `validate` | Resultado de cada regla (`OK`/`WARN`/`FAIL`) y valor medido. |
| Fin | `RESUMEN` con estado (`OK`, `OK_CON_ADVERTENCIAS`, `FALLO`, `FALLO_CALIDAD`, `OMITIDA_CANDADO`), hora de inicio y fin, duración total. |
| Errores | Nivel `ERROR` con etapa, tipo de excepción, mensaje y *traceback*; el `RESUMEN` incluye `error=<Tipo>: <mensaje>`. |

**El *consumer*** registra en cada *flush*: archivos escritos, mensajes, rango de *offsets* por partición, *lag* del grupo, y cada `commit`. **El *producer*** registra cada minuto: eventos enviados, confirmados y fallidos (del *delivery callback*), y eventos con errores inyectados por tipo.

**Ejemplo de una corrida:**

```text
2026-12-03T18:05:00.012Z | INFO  | run_id=7f3a9c1e | etapa=pipeline  | inicio | git=a1b2c3d loop=300 pendientes=6
2026-12-03T18:05:00.015Z | INFO  | run_id=7f3a9c1e | etapa=extract   | omitido | motivo=snapshot_vigente edad_h=3.2
2026-12-03T18:05:01.420Z | INFO  | run_id=7f3a9c1e | etapa=transform | fin | archivos=6 leidas=5832 validas=5641 dup_event_id=12 dup_doble_clic=118 rechazadas=61 (producto_inexistente=55 campo_nulo=6) dur_s=1.40
2026-12-03T18:05:02.107Z | INFO  | run_id=7f3a9c1e | etapa=load      | fin | dim_producto_ins=0 dim_producto_upd=0 dim_usuario_ins=3 hechos_ins=5641 hechos_existentes=0 dur_s=0.68
2026-12-03T18:05:02.190Z | WARN  | run_id=7f3a9c1e | etapa=validate  | frescura | max_ts_edad_min=11.4 umbral=10
2026-12-03T18:05:02.192Z | INFO  | run_id=7f3a9c1e | etapa=pipeline  | RESUMEN | estado=OK_CON_ADVERTENCIAS inicio=18:05:00.012 fin=18:05:02.192 dur_s=2.18 leidas=5832 cargadas=5641 descartadas=191
```

Con esto se responde sin abrir la base: ¿corrió?, ¿cuándo?, ¿cuánto tardó?, ¿cuánto leyó, cargó y descartó y por qué?, ¿qué falló?

---

## 6. Propuestas de implementación

Las tres propuestas comparten **las mismas fuentes (5.1), preguntas (5.2) y modelo de datos (5.3)**. Cambian las herramientas y la forma de construir cada pieza.

### Propuesta A — Scripts Python + pandas en micro-lotes, orquestados por una CLI secuencial

**En qué consiste:** lo descrito en la sección 5. Procesos Python independientes y simples; Kafka como *buffer*; *landing* en archivos; transformación en `pandas`; carga con *upserts* SQL; Metabase encima.

| Pieza | Herramienta | Implementación |
|---|---|---|
| Infraestructura | Docker Compose | `kafka` (apache/kafka, KRaft), `postgres:16`, `metabase` |
| Ingesta *batch* | `requests` | `extract_catalog.py` → JSON en `data/raw/catalogo/` |
| Ingesta *streaming* | `confluent-kafka` | `consumer.py` → JSONL, commit manual |
| Transformación | `pandas` | `transform.py`, bloques de 50 archivos |
| Carga | `SQLAlchemy` + `psycopg2` | `load.py`, `COPY` a *staging* + `ON CONFLICT` |
| Orquestación | CLI propia | `pipeline.py run --loop 300` con candado |
| Entrega | Metabase | Vistas `mart.*` |

**Para agregar o cambiar algo:** una métrica nueva = columna en `transform.py` + `ALTER TABLE` en `sql/` + vista en `mart`. Una fuente nueva = un script `extract_<fuente>.py` y un paso más en `pipeline.py`. Todo es Python y SQL legibles en un mismo repo.

- **Ventaja principal:** la complejidad operativa más baja. Usa exactamente las librerías ya declaradas e instaladas, se depura con un *breakpoint* y cabe en las 4 semanas de una persona. Cumple todos los objetivos (landing, idempotencia, calidad, logs) sin piezas extra.
- **Desventaja principal:** no escala horizontalmente. `pandas` procesa en memoria en una sola máquina y la latencia mínima real es la del micro-lote (~5 min). Con decenas de millones de eventos por día habría que reescribir la transformación.

### Propuesta B — Spark Structured Streaming + dbt + Airflow

**En qué consiste:** pila «de manual» de *big data*. Spark lee Kafka directamente y escribe *landing* y *staging*; dbt modela la estrella dentro de PostgreSQL; Airflow orquesta.

| Pieza | Herramienta | Implementación |
|---|---|---|
| Infraestructura | Docker Compose | Kafka, PostgreSQL, Spark (master + worker), Airflow (webserver, scheduler, su propia BD), Metabase |
| Ingesta *batch* | Airflow `HttpOperator` | DAG diario guarda `/products` en *landing* |
| Ingesta *streaming* | Spark Structured Streaming | `readStream.format("kafka")` → `writeStream` JSON a *landing* con *checkpoint*; segundo *stream* a `stg` por JDBC con `foreachBatch` |
| Transformación | Spark + dbt | Limpieza y deduplicación con `dropDuplicates(["event_id"])` + *watermark*; modelos dbt `stg_` → `dim_`/`fct_` incrementales con `unique_key` |
| Calidad | dbt tests | `unique`, `not_null`, `relationships`, `accepted_values` |
| Orquestación | Airflow | DAG: `extract_catalog >> dbt_run >> dbt_test` cada 5 min |
| Entrega | Metabase | Igual que A |

```python
# Pseudocódigo del job de Spark
events = (spark.readStream.format("kafka")
          .option("subscribe", "eventos_navegacion").load()
          .select(from_json(col("value").cast("string"), schema).alias("e")).select("e.*")
          .withWatermark("event_ts", "10 minutes")
          .dropDuplicates(["event_id"]))
events.writeStream.foreachBatch(write_to_staging_jdbc) \
      .option("checkpointLocation", "/chk/eventos").trigger(processingTime="1 minute").start()
```

**Para agregar o cambiar algo:** una métrica nueva = un modelo dbt (SQL) más un test; cambios en el *stream* requieren redeplegar el job de Spark y, a veces, limpiar el *checkpoint*.

- **Ventaja principal:** escala a volúmenes reales y da latencia de ~1 minuto; dbt aporta linaje, documentación y pruebas declarativas casi gratis.
- **Desventaja principal:** son ~8 contenedores (JVM de Spark, Airflow con su propia base, *scheduler*) para procesar 20 productos y unos MB de eventos al día. El costo de instalarlo, depurarlo en Windows y aprender tres herramientas nuevas consume la mayor parte de las 4 semanas, y además deja sin usar `pandas`, el stack declarado en la propuesta.

### Propuesta C — ELT dentro de PostgreSQL (JSONB + SQL)

**En qué consiste:** Python solo mueve datos; toda la transformación vive en SQL dentro de PostgreSQL.

| Pieza | Herramienta | Implementación |
|---|---|---|
| Ingesta | `requests`, `confluent-kafka` | Igual que A (los archivos de *landing* se mantienen) y además se insertan crudos en `raw.eventos(payload JSONB, archivo, offset)` |
| Transformación | SQL en PostgreSQL | Procedimiento `dw.sp_cargar()` que extrae campos con `payload->>'action'`, deduplica con `DISTINCT ON`, valida con `JOIN` al catálogo y hace `INSERT ... ON CONFLICT` |
| Orquestación | `pg_cron` o la CLI de A | `CALL dw.sp_cargar()` cada 5 min |
| Entrega | Metabase | Igual que A; opcionalmente vistas materializadas |

```sql
-- Pseudocódigo del procedimiento
INSERT INTO dw.fact_interacciones (...)
SELECT DISTINCT ON (payload->>'user_id', payload->>'product_id', payload->>'action', payload->>'event_ts')
       (payload->>'event_id')::uuid, p.producto_key, ...
FROM raw.eventos r
JOIN dw.dim_producto p ON p.producto_id = (r.payload->>'product_id')::int
WHERE r.cargado = false
ON CONFLICT (evento_id) DO NOTHING;
UPDATE raw.eventos SET cargado = true WHERE cargado = false;
```

**Para agregar o cambiar algo:** modificar el procedimiento SQL y redeplegarlo con un script de migración.

- **Ventaja principal:** muy eficiente (los datos no salen de la base) y transaccional por naturaleza; menos código Python.
- **Desventaja principal:** la lógica de limpieza (cuarentena por motivo, reglas de nulos, conteos detallados para el log) queda en PL/pgSQL, más difícil de probar unitariamente y de registrar en archivos `.log`. Además, el objetivo 5 del curso pide rutinas de limpieza con `pandas` y quedarían casi vacías.

### Comparación

| Criterio | A: Python + pandas | B: Spark + dbt + Airflow | C: ELT en PostgreSQL |
|---|---|---|---|
| Latencia de datos | ~5 min | ~1 min | ~5 min |
| Volumen que soporta cómodo | Hasta ~10 M eventos/día en una laptop | Ilimitado (escala con *workers*) | Decenas de M (limitado por la BD) |
| Contenedores | 3 | ~8 | 3 |
| Herramientas nuevas que aprender | 0 (todas declaradas) | Spark, dbt, Airflow | PL/pgSQL avanzado |
| Pruebas unitarias de la limpieza | Fáciles (`pytest` sobre funciones) | Medias (dbt tests + Spark local) | Difíciles |
| Logs detallados en `.log` | Nativos | Repartidos entre Spark, Airflow y dbt | Requiere `RAISE NOTICE` + captura |
| Riesgo de no terminar en 4 semanas | Bajo | Alto | Medio |

### Decisión: **Propuesta A**

Se elige la Propuesta A por razones que vienen del problema, no de la herramienta:

1. **Las preguntas no piden más de lo que A da.** P1 dice «en tiempo real», pero la decisión que apoya (mover presupuesto o lanzar una promoción) se toma en horas. Una frescura de 5 minutos alcanza; el minuto que ganaría B no cambia ninguna decisión del gerente. P2, P3 y P4 son agregados diarios u horarios.
2. **El volumen es pequeño.** 20 productos y, en operación normal, ~86,000 eventos (~26 MB) al día. Incluso la prueba de estrés (~1.3 GB/día) se procesa en micro-lotes de unos miles de filas cada 5 minutos, que `pandas` resuelve en segundos. Spark se justificaría con un orden de magnitud o dos más.
3. **Quién lo usa y quién lo opera.** El usuario es un solo gerente que mira un tablero; quien lo construye y mantiene es una sola persona. Tres contenedores y código Python/SQL en un repo es lo que esa persona puede entender, depurar y documentar en un README.
4. **El tiempo que queda.** Quedan 4 semanas (17/11 – 14/12/2026). A usa las librerías ya instaladas y el código del notebook 0; B gastaría la primera mitad del plazo en infraestructura.
5. **Cubre todos los objetivos.** *Landing* inmutable (obj. 4), limpieza en `pandas` (obj. 5), idempotencia por `ON CONFLICT` + `meta.archivos_procesados` (obj. 7) y logs detallados (obj. 9) salen naturalmente de A, mientras que C debilita el obj. 5 y la observabilidad.

**Salida de escape:** como *landing* conserva todo en crudo y el modelo está en PostgreSQL, si el volumen creciera se puede reemplazar solo `transform.py` por un job de Spark (pieza de B) o mover la lógica a SQL (pieza de C) sin tocar fuentes, modelo ni tablero.



## 7. Criterios de éxito

El criterio principal: **el flujo funciona completo, de punta a punta, desde un *clone* limpio**. Los demás criterios lo hacen medible.

| # | Criterio | Cómo se mide | Valor esperado | Valor hoy |
|---|---|---|---|---|
| 1 | **Reproducible desde cero** | Desde un *clone* limpio: `cp .env.example .env`, `docker compose up -d`, `uv sync`, `uv run pipeline-clickstream run`. Se cronometra. | ≤ 15 min hasta ver datos en el tablero, sin pasos fuera del README. | No medible (falta Compose). |
| 2 | **Extracción del catálogo** | Log de `extract`: status, productos y latencia. | Status 200, 20 productos, < 5 s incluyendo reintentos. | **200, 20 productos, 10,640 B; 0.49–0.54 s en caliente, ~2.7 s en frío** (19/11/2026). |
| 3 | **Sin pérdida de mensajes** | Con *backfill* de semilla fija: `confirmados` (log del *producer*) vs. líneas únicas por `event_id` en `data/raw/eventos/`. Repetir matando el *consumer* (`docker kill` / Ctrl+C) a mitad. | Diferencia = 0 en ambas pruebas. | No medido. |
| 4 | **Conciliación de filas** | Regla de `validate.py`: `leidas = cargadas + ya_existentes + duplicadas + rechazadas`. | 100 % de las corridas cuadran. | No medido. |
| 5 | **Idempotencia** | Ejecutar `run --reprocess` dos veces seguidas sobre los mismos archivos y comparar `COUNT(*)` y `SUM(monto_venta)` de `fact_interacciones` y conteos de dimensiones. | Conteos y sumas idénticos; 2.ª corrida con `hechos_ins=0`. | No medido. |
| 6 | **Limpieza efectiva** | Con errores inyectados conocidos (semilla fija): comparar rechazados y deduplicados contra lo inyectado. | 100 % de dobles clics eliminados, 100 % de `product_id` inexistentes en cuarentena, 0 filas válidas descartadas. | No medido. |
| 7 | **Integridad del modelo** | `SELECT COUNT(*)` de hechos con FK nula; `evento_id` duplicados; filas con `es_vista+es_carrito+es_compra <> 1`. | 0, 0 y 0. | No medido. |
| 8 | **Frescura (latencia de punta a punta)** | `now() - max(ts_evento)` en la tarjeta de salud del tablero con `--loop 300` y *consumer* activo. | ≤ 6 min (5 de micro-lote + 1 de *flush*). | No medido. |
| 9 | **Rendimiento de la corrida** | `dur_s` del `RESUMEN` con un *backfill* de 7 días (~600,000 eventos) y en operación normal (~300 eventos por micro-lote). | Backfill ≤ 3 min; micro-lote normal ≤ 10 s. | No medido. |
| 10 | **Las 4 preguntas se responden** | El tablero muestra P1–P4 con datos; cada vista `mart.v_p*` devuelve filas y coincide con un cálculo independiente en `pandas` sobre *landing* (notebook 1). | 4/4 tarjetas con datos; diferencia 0 entre SQL y `pandas`. | 0/4 (sin modelo aún). |
| 11 | **Observabilidad suficiente** | Revisar solo `logs/`: cada corrida tiene inicio, fin, duración, leídas/cargadas/descartadas por motivo y estado. Provocar un error (apagar PostgreSQL) y verificar que aparece con etapa y *traceback*. | 100 % de corridas con `RESUMEN`; el error se identifica sin abrir la base. | No existe aún. |
| 12 | **Pruebas automatizadas** | `uv run pytest`. | Todas pasan; cubren nulos, doble clic, ids inexistentes e idempotencia. | 0 pruebas. |
