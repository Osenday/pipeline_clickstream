# Pipeline Clickstream & E-commerce
---

**Integrantes:** Oscar Senday (individual).

**Problemática**

*Stakeholder:* Gerente.

El problema central que se busca resolver es la actual incapacidad del negocio para correlacionar el comportamiento de navegación de los usuarios en tiempo real con el desempeño comercial del catálogo, lo que genera oportunidades de venta perdidas y un uso ineficiente de los recursos. Al carecer de una visibilidad integrada sobre los picos de tráfico horario y la discrepancia entre las categorías más visualizadas frente a las compras finales, la gerencia opera a ciegas; esto le impide reasignar dinámicamente el presupuesto de marketing hacia productos en tendencia, ajustar precios o promociones de manera ágil para revertir altas tasas de abandono, y anticipar la escala de su infraestructura web para soportar eventos de alta demanda

## **Objetivos**
---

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
## **Fuentes de datos**
---

**1. FakeStoreAPI (Catálogo de Productos - Origen Batch)**

- **Qué es:** Una API REST pública y gratuita que simula el catálogo *backend* de una tienda de comercio electrónico, proporcionando información estandarizada de productos (título, precio, categoría, descripción).

- **Formato:** JSON.

- **Cómo se obtiene:** Mediante peticiones HTTP (método GET) al _endpoint_ de productos (`/products`) utilizando librerías como `requests` en Python.

- **Restricciones de acceso:** Ninguna. Es una API pública de prueba que no requiere autenticación, _tokens_ o _API keys_.

- **Frecuencia de actualización:** Lotes (_Batch_). Al tratarse de dimensiones estáticas (el catálogo de la tienda), el _pipeline_ la consultará una vez al día o al inicio de la ejecución para identificar si hay nuevos productos.

- **Volumen aproximado:** Muy bajo. Retorna un _array_ de 20 productos por defecto, representando apenas unos pocos kilobytes (KB) de datos estáticos, lo que la hace ideal para procesar dimensiones rápidamente.

- Muestra de respuesta:

```python
[
  {
    "id": 1,
    "userId": 1,
    "date": "2020-03-02T00:00:00.000Z",
    "products": [
      {
        "productId": 1,
        "quantity": 4
      },
      {
        "productId": 2,
        "quantity": 1
      },
      {
        "productId": 3,
        "quantity": 6
      }
    ],
    "__v": 0
  },
  {
    "id": 2,
    "userId": 1,
    "date": "2020-01-02T00:00:00.000Z",
    "products": [
      {
        "productId": 2,
        "quantity": 4
      },
      {
        "productId": 1,
        "quantity": 10
      },
      {
        "productId": 5,
        "quantity": 2
      }
    ],
    "__v": 0
  },
  {
    "id": 3,
    "userId": 2,
    "date": "2020-03-01T00:00:00.000Z",
    "products": [
      {
        "productId": 1,
        "quantity": 2
      },
      {
        "productId": 9,
        "quantity": 1
      }
    ],
    "__v": 0
  },
  {
    "id": 4,
    "userId": 3,
    "date": "2020-01-01T00:00:00.000Z",
    "products": [
      {
        "productId": 1,
        "quantity": 4
      }
    ],
    "__v": 0
  },
  {
    "id": 5,
    "userId": 3,
    "date": "2020-03-01T00:00:00.000Z",
    "products": [
      {
        "productId": 7,
        "quantity": 1
      },
      {
        "productId": 8,
        "quantity": 1
      }
    ],
    "__v": 0
  },
  {
    "id": 6,
    "userId": 4,
    "date": "2020-03-01T00:00:00.000Z",
    "products": [
      {
        "productId": 10,
        "quantity": 2
      },
      {
        "productId": 12,
        "quantity": 3
      }
    ],
    "__v": 0
  },
  {
    "id": 7,
    "userId": 8,
    "date": "2020-03-01T00:00:00.000Z",
    "products": [
      {
        "productId": 18,
        "quantity": 1
      }
    ],
    "__v": 0
  }
]
```

**2. Simulador de Eventos de Navegación (Clickstream - Origen Streaming)**

- **Qué es:** Un _producer_ de Kafka programado en Python (utilizando librerías como `confluent-kafka` y `Faker`) que actúa como una fuente ficticia. Este _script_ genera sintéticamente los clics y visualizaciones de los usuarios sobre los productos extraídos de la FakeStoreAPI.

- **Formato:** Mensajes JSON publicados individualmente en un _topic_ de Kafka (ej. `eventos_navegacion`).

- **Cómo se obtiene:** Los datos son consumidos por un _script_ (el _consumer_) que está suscrito al _topic_ de Kafka dentro de la red de contenedores de Docker.

- **Restricciones de acceso:** Acceso interno restringido a los servicios que estén dentro de la red de Docker y cuenten con el puerto y la dirección del _broker_ de Kafka (ej. `localhost:9092`).

- **Frecuencia de actualización:** Tiempo real (_Streaming_). El _producer_ emite mensajes de forma continua, inyectando un nuevo evento de interacción cada par de segundos o milisegundos.

- **Volumen aproximado:** Moderado y continuo. Dependiendo de la configuración del _delay_ en el _script_, puede generar desde 1,000 hasta cientos de miles de pequeños archivos JSON al día (varios megabytes o gigabytes diarios en un escenario de carga estresada), permitiendo probar la robustez del procesamiento de colas.

## Herramientas
---

Para la gestión del entorno y configuración se utiliza:
- `python-dotenv`
Para la ingesta y generación de datos (API y Kafka):
- `requests`
- `Faker`
- `confluent-kafka`
La transformación, limpieza y manejo de memoria:
- `pandas`
- `gc`
- `json`
- `os`
En la carga analítica (PostgreSQL):
- `SQLAlchemy`
- `psycopg2-binary`

## Preguntas
---

- ¿Cuáles son los 5 productos más visualizados del día en tiempo real y a qué categoría pertenecen?
- Qué categorías de productos presentan un alto volumen de "vistas" pero una baja tasa de eventos de "agregar al carrito" o "compra"?
- Cuáles son las horas pico en las que se registra el mayor volumen de interacciones (clics) de los usuarios en la plataforma?
- ¿Cuál es el precio promedio de los productos que los usuarios deciden comprar frente al precio promedio de los productos que únicamente visualizan y abandonan?

## Flowchart
---

![[Flujo Conceptual de Datos - Clickstream E-commerce.png]]
**1. Generación (Orígenes de los Datos)**

- **Catálogo de Productos (API Externa):** La fuente es una API REST (FakeStoreAPI) que expone el inventario actual. Proporciona estructura descriptiva: `id_producto`, `titulo`, `precio`, `categoria`.
- **Eventos de Navegación (Sintéticos):** Generados mediante un _script_ generador (perfiles de usuario aleatorios interactuando con el catálogo).
    - _Estructura generada:_ `id_usuario`, `id_producto`, `accion` (view, add_to_cart, purchase), `timestamp`.
    - _Por qué:_ Esta estructura emula el _payload_ estándar de un rastreador de analítica web (como Google Analytics o un pixel nativo), capturando exactamente quién hizo qué, a qué producto y en qué milisegundo, permitiendo reconstruir el embudo de conversión.


**2. Ingesta (Adquisición y Transporte)**

- **Vía Batch (Catálogo):** Se ejecuta una vez al día (o al inicio del _pipeline_). Se extrae el JSON completo de la API y se guarda intacto en una capa cruda (_landing zone_) para tener un respaldo histórico del inventario antes de cualquier cambio.
- **Vía Streaming (Eventos):** Se ingieren de forma continua en tiempo real mediante un sistema de colas/mensajería.
    - _Consideraciones:_ El sistema debe actuar como amortiguador (_buffer_). Si hay un pico de tráfico sintético, la cola retiene los mensajes ordenados cronológicamente asegurando que ningún clic se pierda antes de pasar a la siguiente fase.


**3. Transformación (Procesamiento y Limpieza)**

- **Extracción cruda:** Lectura de los archivos JSON del catálogo y los lotes de mensajes de la cola.
- **Limpieza y Tipado:** Conversión de los _timestamps_ de texto a formato fecha/hora (UTC).
- **Deduplicación:** Eliminación de eventos idénticos generados en el mismo milisegundo por el mismo usuario (simulando clics accidentales dobles).
- **Integridad referencial:** Filtrado de eventos. Si un usuario interactuó con un `id_producto` que no existe en el JSON del catálogo extraído, ese evento se aísla o descarta.


**4. Almacenamiento (Modelado Analítico)** El destino es una base de datos relacional estructurada en un Modelo Estrella:

- **Tablas de Dimensiones (El "Contexto"):**
    - `Dim_Producto`: Contiene categoría, nombre y precio. _Por qué es dimensión:_ Son los atributos estáticos por los cuales el negocio quiere agrupar y filtrar (ej. "filtrar por categoría Electrónica").
    - `Dim_Usuario`: Perfil del comprador.
    - `Dim_Tiempo`: Jerarquía de fecha (año, mes, día, hora).
- **Tabla de Hechos (La "Acción"):**
    - `Fact_Interacciones`: Contiene las llaves foráneas hacia las dimensiones y la métrica de la acción (ej. 1 para vista, 1 para compra). _Por qué es hecho:_ Registra el evento transaccional atómico e inmutable (el clic) que ocurre en la tienda, permitiendo sumar y contabilizar el tráfico.


**5. Entrega (Consumo Final)**

- **Dashboard de Inteligencia de Negocios (BI):** Los datos modelados no se quedan en la base de datos; alimentan directamente un tablero visualizado por el Gerente de E-commerce.
- **Uso práctico:** El tablero ejecuta consultas SQL por detrás hacia el Modelo Estrella para mostrar gráficas actualizadas: un ranking de los 5 productos más vistos del día y una gráfica de barras con las tasas de abandono de carritos agrupadas por categoría.

## Viabilidad del Proyecto
---

**¿Los datos se pueden obtener desde ya?** Sí, de forma inmediata y legal. El catálogo de productos se consume de FakeStoreAPI, la cual es una interfaz pública que no requiere tokens, autenticación ni aprobación de acceso. Por otro lado, los datos de navegación son sintéticos; se generarán programáticamente mediante un _producer_ de Kafka en Python usando la librería `Faker`. Este script fabricará perfiles de usuario e interacciones aleatorias vinculadas directamente a los IDs de los productos de la API, cumpliendo estrictamente con el enfoque permitido de simulación de datos.

**¿Las preguntas se pueden responder con esos datos?** Sí, cada pregunta estratégica tiene una correspondencia directa con los campos disponibles extraídos e integrados:

- **Rendimiento de Catálogo (Top 5 productos):** Usa los campos `product_id`, `title` y `category` del catálogo de la API, cruzados con el conteo de la variable `action == 'view'` de los mensajes del _streaming_.
    
- **Embudos de Conversión:** Usa `category` de la API y contabiliza las transiciones cronológicas de la variable `action` ('view' -> 'add_to_cart' -> 'purchase') del _streaming_.
    
- **Patrones de Tráfico Horario:** Extrae la hora del campo `timestamp` y contabiliza el volumen global de interacciones de Kafka.
    
- **Sensibilidad al Precio:** Compara el campo `price` de la API, segmentando la agregación matemática en dos bloques según el valor del campo `action` ('purchase' frente a 'view') de Kafka.
    

**¿El alcance cabe en el tiempo que queda?** El alcance es totalmente viable y seguro para un margen de 4 semanas. Al utilizar una API simplificada y datos generados sintéticamente, se elimina el riesgo crítico de lidiar con bloqueos de _scraping_, límites de red o limpieza de datos reales inconsistentes. El esfuerzo se concentra exclusivamente en ensamblar la arquitectura, mapear el modelo y asegurar el flujo de los contenedores.

A continuación, el plan de trabajo estructurado a partir del 17 de noviembre de 2026 para un equipo de dos desarrolladores (Ingeniero A y Ingeniero B):


| **Semana** | **Actividad**                                                                                                                                          | **Fecha de estimada de inicio** | **Fecha estimada de término** | **Responsable** |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------- | ----------------------------- | --------------- |
| Semana 1   | Configuración de entorno local (`uv`), redacción de scripts de ingesta (extracción API y simulación de producer Kafka) y almacenamiento _raw_ en JSON. | 17/11/2026                      | 23/11/2026                    | Ingeniero A     |
| Semana 1   | Levantamiento de la infraestructura mediante Docker Compose (Kafka, Zookeeper/KRaft, PostgreSQL) y pruebas de red interna.                             | 17/11/2026                      | 23/11/2026                    | Ingeniero B     |
| Semana 2   | Desarrollo de scripts en Pandas para limpieza de nulos, estandarización de _timestamps_ y unificación temporal de los catálogos en memoria.            | 24/11/2026                      | 30/11/2026                    | Ingeniero A     |
| Semana 2   | Diseño DDL del esquema en PostgreSQL (modelo estrella: dimensiones y hechos) y creación física de las tablas con llaves primarias/foráneas.            | 24/11/2026                      | 30/11/2026                    | Ingeniero B     |
| Semana 3   | Implementación de carga a PostgreSQL con SQLAlchemy, configurando lógicas de `UPSERT` para garantizar la idempotencia de los datos.                    | 01/12/2026                      | 07/12/2026                    | Ingeniero A     |
| Semana 3   | Despliegue del contenedor de Metabase, conexión a la base de datos PostgreSQL y creación del _dashboard_ preliminar para el _stakeholder_.             | 01/12/2026                      | 07/12/2026                    | Ingeniero B     |
| Semana 4   | Orquestación secuencial del _pipeline_(ingesta -> limpieza -> carga) y ejecución de pruebas integrales de consistencia de datos de punta a punta.      | 08/12/2026                      | 14/12/2026                    | Ingeniero A     |
| Semana 4   | Documentación técnica en README (instrucciones de ejecución), limpieza del código fuente y validación final de métricas en Metabase.                   | 08/12/2026                      | 14/12/2026                    | Ingeniero B     |
## **Alternativas consideradas**
---

- Los dataset de **Dunnhumby** e **Instacart** se consideraron para el proyecto. sin embargo, derivado del objetivo de obtener un proyecto completamente funcionan, se descartaron debido a la necesidad del procesamiento de datos que añade mayor complejidad.