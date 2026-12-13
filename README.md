# FleetLogix: from an empty PostgreSQL schema to a cloud data platform

**English** · [Español](#español)

End-to-end data engineering project for FleetLogix, a fictional last-mile logistics company with 200 vehicles operating in 5 Colombian cities (Bogotá, Medellín, Cali, Barranquilla, Cartagena). Starting from a PostgreSQL database with 6 empty tables, I generated realistic synthetic data, wrote and optimized the analytical SQL, built a Snowflake data warehouse with a daily ETL pipeline, and designed a serverless AWS architecture for real-time operations.

Capstone project for Module 2 (SQL) of my Data Science program. All data is synthetic.

**Stack:** PostgreSQL 18 · SQL · Python (pandas, psycopg2, Faker) · Snowflake · AWS (API Gateway, Lambda, DynamoDB, S3, RDS, SNS, EventBridge, CloudWatch, IAM) · boto3 · Jupyter

## Highlights

| Area | Result |
|---|---|
| Synthetic data | **505,650 records** across 6 tables, loaded in ~28 s with bulk inserts; **37 automated quality checks** pass (referential integrity, time consistency, vehicle capacity, no overlapping trips) |
| SQL optimization | Total runtime of 8 business queries cut from **400.8 ms to 207.7 ms (−48.2%)** with 5 covering/partial indexes designed from `EXPLAIN ANALYZE` plans; results verified identical before and after |
| Data warehouse | Snowflake star schema: 1 fact table (**399,996 deliveries**), 6 dimensions, SCD Type 2 on vehicles and drivers, secure views per role, 30-day Time Travel |
| ETL pipeline | Full + incremental loads with a watermark and 24 h overlap, single transaction per load, 7 data quality rules (0 rejected rows); re-running a daily load inserts 0 duplicates |
| Cloud architecture | Serverless AWS design sized on real event volume (**2.68 M requests/month**) at an estimated **USD 19.79/month** (budget: USD 50); real-time alert when a truck drifts more than 5 km off its route |

## Issues found in the course starter code

The course provides template code for each stage. I tested it before building on it, and several parts would have produced wrong numbers or failed in production. The original Query 9 and Lambda functions are kept in the repo so the comparison can be reproduced, and every change is explained in the PDF manuals.

- **Query 9 (maintenance cost per km)** joined trips and maintenance records in the same step, multiplying rows: kilometers were inflated up to **33×** and cost per km about **20×**. Rewritten with one CTE per child table.
- **ETL delivery-time rule** computed "delivered minus scheduled" and dropped negative values. That discarded **43% of deliveries**, the ones that arrived early. My version measures from trip departure and rejects only impossible records.
- **Warehouse keys:** the template loaded PostgreSQL IDs as dimension keys and set `customer_key = 1` for every customer, which makes history tracking impossible. Replaced with surrogate keys and real SCD Type 2.
- **Lambda functions** read fields from the top level of the event, but API Gateway delivers them inside `body`. In local simulation they returned HTTP 400 to every app request, and the ETA and route-deviation functions failed on every call.
- **Infrastructure script** left the RDS database unencrypted and publicly accessible, and the initial snapshot always failed. Rewritten with a private, encrypted RDS instance, secrets outside the code and one IAM role per Lambda.
- **Index proposals:** the template's 5 indexes targeted a 20% improvement. Checked against my execution plans, three targeted tables already read in under 0.2 ms, so I designed my own.

## Architecture

![AWS architecture](2.%20Scripts/aws_architecture_diagram.png)

Driver apps send events through API Gateway to 4 Lambda functions: verify deliveries, compute ETA, send an SNS alert on route deviation (the real-time feature), and archive daily history to S3 partitioned by date. DynamoDB holds current state; the local PostgreSQL database migrates to RDS PostgreSQL 18.

The architecture is documented and tested locally but **not deployed**: deploying was optional in the course and requires a credit card. All 4 Lambdas run in the notebook against a local simulator of DynamoDB, SNS and S3 using real PostgreSQL data, and the setup script runs in `plan` mode without connecting to AWS.

## Project stages

| Stage | What I did | Main files |
|---|---|---|
| 1. Data generation | Analyzed the relational model (ER diagram, constraints, proposed improvements) and generated data with Faker (es_CO, fixed seed) enforcing business rules | [`01_data_generation.py`](2.%20Scripts/01_data_generation.py), [notebook](1.%20Notebooks/Avance_1_DataGeneration.ipynb) |
| 2. SQL analysis | 8 business queries (CTEs, window functions, conditional aggregation) plus index optimization measured with a benchmark script (median of 5 runs) | [`02_queries_analysis.sql`](2.%20Scripts/02_queries_analysis.sql), [`03_optimization_indexes.sql`](2.%20Scripts/03_optimization_indexes.sql), [notebook](1.%20Notebooks/Avance_2_SQLAnalysis.ipynb) |
| 3. Data warehouse | Star schema in Snowflake (grain: one completed delivery) and a Python ETL from PostgreSQL with scheduled daily loads | [`04_dimensional_model.sql`](2.%20Scripts/04_dimensional_model.sql), [`05_etl_pipeline.py`](2.%20Scripts/05_etl_pipeline.py), [notebook](1.%20Notebooks/Avance_3_DataWarehouse.ipynb) |
| 4. Cloud | Serverless AWS architecture, 4 Lambdas, infrastructure as code with boto3, cost model and monitoring | [`lambda_functions/`](2.%20Scripts/lambda_functions), [notebook](1.%20Notebooks/Avance_4_CloudArchitecture.ipynb) |

### Some business findings

- Shift 2 handles 42.7% of deliveries; Shift 3 is the least punctual.
- On-time rate depends heavily on the definition: 50% with zero tolerance, 91% with a 30-minute tolerance.
- Premium customers are 22.7% of the base but generate 30.9% of revenue.
- Motorcycles are the most expensive vehicle type per kilometer.

## How to run it

Requirements: PostgreSQL 15+, Python 3.10+.

```bash
pip install -r requirements.txt
cp .env.example .env        # add your PostgreSQL password (and Snowflake credentials for stage 3)

# 1. Create the "fleetlogix" database, run 4. Evidencias/scripts_apoyo/00_fleetlogix_db_schema.sql, then:
python "2. Scripts/01_data_generation.py"

# 2. Benchmark queries without and with indexes
python "4. Evidencias/scripts_apoyo/02_queries_benchmark.py" antes
python "4. Evidencias/scripts_apoyo/02_queries_benchmark.py" despues

# 3. ETL (dry run without Snowflake; use "completa" / "diaria" for real loads)
python "2. Scripts/05_etl_pipeline.py" prueba

# 4. AWS infrastructure plan (no AWS account needed)
python "4. Evidencias/scripts_apoyo/06_aws_setup.py" plan
```

The notebooks also run offline: they read saved results from `4. Evidencias/`. Step-by-step details are in the PDF manuals.

## Documentation

All documentation is in Spanish:

- [Project guide](3.%20Documentaci%C3%B3n/README.pdf)
- [Data model analysis and ER diagram](3.%20Documentaci%C3%B3n/Avance_1_Analisis_Modelo.pdf)
- [SQL queries and optimization manual](3.%20Documentaci%C3%B3n/Manual_Consultas_SQL.pdf)
- [Data warehouse and ETL manual](3.%20Documentaci%C3%B3n/Manual_ETL_DataWarehouse.pdf)
- [AWS technical architecture](3.%20Documentaci%C3%B3n/Arquitectura_Tecnica.pdf)
- [Data dictionary](3.%20Documentaci%C3%B3n/data_dictionary.xlsx)

## Author

**Juan Pablo Luna Moreno** · Cali, Colombia · [GitHub](https://github.com/jplunamoreno2)

---

## Español

Proyecto de ingeniería de datos de punta a punta para FleetLogix, una empresa ficticia de logística de última milla con 200 vehículos en 5 ciudades de Colombia (Bogotá, Medellín, Cali, Barranquilla y Cartagena). Partí de una base PostgreSQL con 6 tablas vacías: generé datos sintéticos realistas, escribí y optimicé las consultas analíticas, construí un Data Warehouse en Snowflake con un pipeline ETL diario y diseñé una arquitectura serverless en AWS para la operación en tiempo real.

Proyecto Integrador del Módulo 2 (SQL) de mi programa de Data Science. Todos los datos son sintéticos.

**Tecnologías:** PostgreSQL 18 · SQL · Python (pandas, psycopg2, Faker) · Snowflake · AWS (API Gateway, Lambda, DynamoDB, S3, RDS, SNS, EventBridge, CloudWatch, IAM) · boto3 · Jupyter

### Resultados principales

| Área | Resultado |
|---|---|
| Datos sintéticos | **505.650 registros** en 6 tablas, cargados en unos 28 s con inserción masiva; pasan **37 validaciones automáticas** (integridad referencial, consistencia temporal, capacidad de los vehículos, sin viajes simultáneos) |
| Optimización SQL | El tiempo total de 8 consultas de negocio bajó de **400,8 ms a 207,7 ms (−48,2%)** con 5 índices cubrientes y parciales diseñados a partir de `EXPLAIN ANALYZE`; los resultados son idénticos antes y después |
| Data Warehouse | Modelo en estrella en Snowflake: 1 tabla de hechos (**399.996 entregas**), 6 dimensiones, SCD tipo 2 en vehículos y conductores, vistas seguras por rol y Time Travel de 30 días |
| Pipeline ETL | Carga completa e incremental con marca de agua y traslape de 24 h, una sola transacción por carga y 7 reglas de calidad (0 rechazos); repetir la carga diaria inserta 0 duplicados |
| Arquitectura en la nube | Diseño serverless en AWS dimensionado con el volumen real (**2,68 M peticiones/mes**), con un costo estimado de **USD 19,79/mes** (límite: USD 50); alerta en tiempo real cuando un camión se aleja más de 5 km de su ruta |

### Problemas encontrados en la plantilla del curso

El curso entrega una plantilla de código para cada avance. La probé antes de construir sobre ella, y varias partes habrían dado cifras incorrectas o fallado en producción. La Query 9 y las Lambdas originales están en el repositorio para que la comparación se pueda reproducir, y cada cambio está explicado en los manuales en PDF.

- **Query 9 (costo de mantenimiento por km):** unía viajes y mantenimientos en el mismo paso, lo que multiplicaba las filas e inflaba los kilómetros hasta **33 veces** y el costo por km unas **20 veces**. La reescribí con una CTE por cada tabla hija.
- **Regla del tiempo de entrega en el ETL:** calculaba "entregada menos programada" y descartaba los valores negativos. Así se perdía el **43% de las entregas**, las que llegaron antes de tiempo. Mi versión mide desde la salida del viaje y rechaza solo los registros imposibles.
- **Llaves del Data Warehouse:** la plantilla usaba los ID de PostgreSQL como llaves y ponía `customer_key = 1` a todos los clientes, lo que impide guardar la historia. Usé llaves sustitutas y un SCD tipo 2 real.
- **Funciones Lambda:** leían los datos del primer nivel del evento, pero API Gateway los envía dentro de `body`. En la simulación local respondieron 400 a todo lo que llega desde la app, y las de ETA y desvío fallaron en todas las llamadas.
- **Script de infraestructura:** dejaba la base RDS sin encriptar y abierta a internet, y el snapshot inicial siempre fallaba. Lo reescribí con RDS privada y encriptada, contraseñas fuera del código y un rol IAM por Lambda.
- **Índices propuestos:** los 5 de la plantilla apuntaban a 20% de mejora. Al revisarlos contra mis planes de ejecución, tres iban sobre tablas que ya se leían en menos de 0,2 ms, así que diseñé los míos.

### Arquitectura

Las apps de los conductores envían eventos por API Gateway a 4 funciones Lambda: verificar entregas, calcular la hora estimada de llegada, alertar por SNS cuando hay desvío de ruta (la funcionalidad en tiempo real) y archivar cada día el histórico en S3 por fecha. DynamoDB guarda el estado actual y la base PostgreSQL local se migra a RDS PostgreSQL 18 (ver el diagrama arriba).

La arquitectura está documentada y probada localmente, pero **no desplegada**: el curso dejaba el despliegue como opcional y crear la cuenta exige tarjeta de crédito. Las 4 Lambdas se ejecutan en el notebook contra un simulador local de DynamoDB, SNS y S3 con datos reales de PostgreSQL, y el script de infraestructura corre en modo `plan` sin conectarse a AWS.

### Avances del proyecto

| Avance | Qué hice | Archivos principales |
|---|---|---|
| 1. Generación de datos | Analicé el modelo relacional (diagrama ER, restricciones, mejoras propuestas) y generé los datos con Faker (es_CO, semilla fija) respetando las reglas del negocio | [`01_data_generation.py`](2.%20Scripts/01_data_generation.py), [notebook](1.%20Notebooks/Avance_1_DataGeneration.ipynb) |
| 2. Análisis SQL | 8 consultas de negocio (CTE, funciones de ventana, agregación condicional) y optimización con índices medida con un script (mediana de 5 ejecuciones) | [`02_queries_analysis.sql`](2.%20Scripts/02_queries_analysis.sql), [`03_optimization_indexes.sql`](2.%20Scripts/03_optimization_indexes.sql), [notebook](1.%20Notebooks/Avance_2_SQLAnalysis.ipynb) |
| 3. Data Warehouse | Modelo en estrella en Snowflake (grano: una entrega completada) y ETL en Python desde PostgreSQL con carga diaria programada | [`04_dimensional_model.sql`](2.%20Scripts/04_dimensional_model.sql), [`05_etl_pipeline.py`](2.%20Scripts/05_etl_pipeline.py), [notebook](1.%20Notebooks/Avance_3_DataWarehouse.ipynb) |
| 4. Nube | Arquitectura serverless en AWS, 4 Lambdas, infraestructura como código con boto3, modelo de costos y monitoreo | [`lambda_functions/`](2.%20Scripts/lambda_functions), [notebook](1.%20Notebooks/Avance_4_CloudArchitecture.ipynb) |

#### Algunos hallazgos de negocio

- El Turno 2 concentra el 42,7% de las entregas; el Turno 3 es el menos puntual.
- La puntualidad depende mucho de la definición: 50% sin tolerancia y 91% con 30 minutos de tolerancia.
- Los clientes Premium son el 22,7% pero generan el 30,9% del ingreso.
- Las motos son el tipo de vehículo más caro por kilómetro.

### Cómo ejecutarlo

Los comandos son los de la sección [How to run it](#how-to-run-it). Los notebooks también corren sin conexión a las bases, porque leen los resultados guardados en `4. Evidencias/`. El paso a paso completo está en la [guía del proyecto](3.%20Documentaci%C3%B3n/README.pdf) y en los manuales de `3. Documentación/`.

### Autor

**Juan Pablo Luna Moreno** · Cali, Colombia · [GitHub](https://github.com/jplunamoreno2)
