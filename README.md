# Pipeline Clickstream & E-commerce

> **Nota:** Descripción temporal. La documentación técnica completa se agregará conforme avance el proyecto.

## Descripción

Pipeline de ingeniería de datos *end-to-end* que integra un catálogo estático de comercio electrónico con un flujo en tiempo real de interacciones de usuarios (clickstream). La información se consolida en un modelo analítico (esquema estrella) que permite identificar patrones de navegación y optimizar estrategias de conversión.

## Problemática

El negocio no puede correlacionar en tiempo real el comportamiento de navegación de los usuarios con el desempeño comercial del catálogo. Sin visibilidad sobre picos de tráfico ni sobre la diferencia entre categorías más vistas y más compradas, la gerencia no puede reasignar presupuesto de marketing, ajustar precios o promociones, ni anticipar la escala de su infraestructura.

## Fuentes de datos

| Fuente | Tipo | Formato | Descripción |
|---|---|---|---|
| [FakeStoreAPI](https://fakestoreapi.com) | Batch | JSON | Catálogo de productos (título, precio, categoría, descripción) vía `GET /products`. |
| Simulador de clickstream | Streaming | JSON | *Producer* de Kafka en Python (`confluent-kafka` + `Faker`) que genera eventos de navegación sobre los productos del catálogo en el *topic* `eventos_navegacion`. |

## Flujo general

1. **Extracción:** batch desde la API y streaming desde Kafka.
2. **Landing:** almacenamiento de respuestas y eventos en su formato original (JSON) para permitir reprocesamiento.
3. **Transformación:** limpieza, estandarización de tipos, manejo de nulos y duplicados, y unión de fuentes.
4. **Modelo analítico:** tablas de hechos y dimensiones con carga idempotente.
5. **Consumo:** consultas SQL o *dashboard* para el stakeholder.

## Preguntas de negocio

- ¿Cuáles son los 5 productos más visualizados del día y a qué categoría pertenecen?
- ¿Qué categorías tienen muchas vistas pero baja tasa de "agregar al carrito" o "compra"?
- ¿Cuáles son las horas pico de interacción de los usuarios?
- ¿Cuál es el precio promedio de los productos comprados frente al de los productos solo visualizados y abandonados?

## Estructura del proyecto

```
data/          # Datos (landing, procesados)
notebooks/     # Exploración y análisis
references/    # Documentación de referencia
src/           # Código fuente del pipeline
```
