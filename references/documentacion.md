# Pipeline Clickstream & E-commerce

**Nombre del proyecto:** No le puesto un nombre frutifantastico.

**Integrantes:** Oscar Senday (individual).

**Problemática**

*Stakeholder:* Gerente.

El problema central que se busca resolver es la actual incapacidad del negocio para correlacionar el comportamiento de navegación de los usuarios en tiempo real con el desempeño comercial del catálogo, lo que genera oportunidades de venta perdidas y un uso ineficiente de los recursos. Al carecer de una visibilidad integrada sobre los picos de tráfico horario y la discrepancia entre las categorías más visualizadas frente a las compras finales, la gerencia opera a ciegas; esto le impide reasignar dinámicamente el presupuesto de marketing hacia productos en tendencia, ajustar precios o promociones de manera ágil para revertir altas tasas de abandono, y anticipar la escala de su infraestructura web para soportar eventos de alta demanda

## **Objetivos**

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

**1. FakeStoreAPI (Catálogo de Productos - Origen Batch)**

- **Qué es:** Una API REST pública y gratuita que simula el catálogo *backend* de una tienda de comercio electrónico, proporcionando información estandarizada de productos (título, precio, categoría, descripción).

- **Formato:** JSON.

- **Cómo se obtiene:** Mediante peticiones HTTP (método GET) al _endpoint_ de productos (`/products`) utilizando librerías como `requests` en Python.

- **Restricciones de acceso:** Ninguna. Es una API pública de prueba que no requiere autenticación, _tokens_ o _API keys_.

- **Frecuencia de actualización:** Lotes (_Batch_). Al tratarse de dimensiones estáticas (el catálogo de la tienda), el _pipeline_ la consultará una vez al día o al inicio de la ejecución para identificar si hay nuevos productos.

- **Volumen aproximado:** Muy bajo. Retorna un _array_ de 20 productos por defecto, representando apenas unos pocos kilobytes (KB) de datos estáticos, lo que la hace ideal para procesar dimensiones rápidamente.


**2. Simulador de Eventos de Navegación (Clickstream - Origen Streaming)**

- **Qué es:** Un _producer_ de Kafka programado en Python (utilizando librerías como `confluent-kafka` y `Faker`) que actúa como una fuente ficticia. Este _script_ genera sintéticamente los clics y visualizaciones de los usuarios sobre los productos extraídos de la FakeStoreAPI.

- **Formato:** Mensajes JSON publicados individualmente en un _topic_ de Kafka (ej. `eventos_navegacion`).

- **Cómo se obtiene:** Los datos son consumidos por un _script_ (el _consumer_) que está suscrito al _topic_ de Kafka dentro de la red de contenedores de Docker.

- **Restricciones de acceso:** Acceso interno restringido a los servicios que estén dentro de la red de Docker y cuenten con el puerto y la dirección del _broker_ de Kafka (ej. `localhost:9092`).

- **Frecuencia de actualización:** Tiempo real (_Streaming_). El _producer_ emite mensajes de forma continua, inyectando un nuevo evento de interacción cada par de segundos o milisegundos.

- **Volumen aproximado:** Moderado y continuo. Dependiendo de la configuración del _delay_ en el _script_, puede generar desde 1,000 hasta cientos de miles de pequeños archivos JSON al día (varios megabytes o gigabytes diarios en un escenario de carga estresada), permitiendo probar la robustez del procesamiento de colas.

## Preguntas

- ¿Cuáles son los 5 productos más visualizados del día en tiempo real y a qué categoría pertenecen?
- Qué categorías de productos presentan un alto volumen de "vistas" pero una baja tasa de eventos de "agregar al carrito" o "compra"?
- Cuáles son las horas pico en las que se registra el mayor volumen de interacciones (clics) de los usuarios en la plataforma?
- ¿Cuál es el precio promedio de los productos que los usuarios deciden comprar frente al precio promedio de los productos que únicamente visualizan y abandonan?
## Viabilidad del Proyecto

- ¿Los datos se pueden obtener desde ya? De forma legal. Si dependes de un permiso o de un acceso que todavía no tienes, la propuesta no es viable. Los datos simulados están permitidos si explicas cómo los generas, como hizo el producer de la Tarea 4.
- ¿Las preguntas se pueden responder con esos datos? Comprueba que cada pregunta usa campos que aparecen en tu muestra.
- ¿El alcance cabe en el tiempo que queda? Es mejor un flujo sencillo que funciona completo que uno ambicioso a medias. Para este punto hay que armar un borrador de plan a 4 semanas (las que les quedan a partir de YA para entregar el proyecto), el plan debe contener las siguientes columnas: semana, actividad, fecha de estimada de inicio, fecha estimada de término y responsable (en caso de que sea un equipo de 2).
## **Alternativas consideradas**

- Los dataset de **Dunnhumby** e **Instacart** se consideraron para el proyecto. sin embargo, derivado del objetivo de obtener un proyecto completamente funcionan, se descartaron debido a la necesidad del procesamiento de datos que añade mayor complejidad.