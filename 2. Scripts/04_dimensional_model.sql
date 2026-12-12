-- =====================================================================
-- FLEETLOGIX - AVANCE 3: DATA WAREHOUSE EN SNOWFLAKE (MODELO ESTRELLA)
-- =====================================================================
--
-- Pasa el modelo transaccional de PostgreSQL (OLTP, pensado para registrar
-- operaciones) a un modelo dimensional (OLAP, pensado para analizar).
--
--                         dim_date   dim_time (x2: programada / entregada)
--                               \     /
--      dim_vehicle ---- FACT_DELIVERIES ---- dim_driver
--                               /     \
--                       dim_route     dim_customer
--
-- Grano de la tabla de hechos: UNA FILA = UNA ENTREGA COMPLETADA.
--
-- Cómo se ejecuta: en Snowsight (Projects > Workspaces/Worksheets), pegar
-- este archivo y correrlo completo ("Run All"). Después se carga con:
--     python "2. Scripts/05_etl_pipeline.py" completa
--
-- AVISO: las tablas se crean con CREATE OR REPLACE. Volver a correr este
-- script borra el Data Warehouse (luego hay que repetir la carga completa).
--
-- Requisito: cuenta de Snowflake en edición ENTERPRISE (la cuenta de prueba
-- permite elegirla). En Standard, el Time Travel llega solo a 1 día y el
-- warehouse no puede tener varios clústeres.
--
-- Cambios frente a la plantilla del curso (A3-04_dimensional_model.sql):
--   1. Las llaves sustitutas (vehicle_key, driver_key, route_key,
--      customer_key) son IDENTITY: Snowflake las numera solo. En la
--      plantilla no tenían valor y el ETL ponía los ID originales.
--   2. dim_customer usa customer_name como llave natural: la fuente no tiene
--      tabla ni ID de clientes. Quité customer_id IDENTITY.
--   3. El warehouse escala solo (multi-clúster) y se suspende solo.
--   4. Time Travel de 30 días se define una vez en el esquema y todas las
--      tablas lo heredan.
--   5. Reemplacé staging_daily_load por tablas temporales que crea el ETL
--      y por etl_batch_log, que guarda las métricas de cada carga en JSON
--      (columna VARIANT).
--   6. Nueva tabla agg_daily_deliveries con los totales diarios
--      pre-calculados para reportes rápidos.
--   7. Vistas seguras con todos los permisos que un rol necesita para
--      usarlas (USAGE sobre warehouse, base y esquema, además de SELECT).
-- =====================================================================


-- =====================================================================
-- 1. WAREHOUSE, BASE DE DATOS Y ESQUEMA
-- =====================================================================
-- SYSADMIN es el rol recomendado para crear objetos (no ACCOUNTADMIN).
USE ROLE SYSADMIN;

-- "Que crezca automáticamente según la necesidad":
--   * AUTO_SUSPEND = 60 / AUTO_RESUME: se apaga tras 60 s sin uso (no gasta
--     créditos) y se prende solo cuando llega una consulta.
--   * MIN/MAX_CLUSTER_COUNT: si muchas consultas llegan a la vez, Snowflake
--     agrega clústeres (hasta 3) y los retira cuando baja la carga.
--   * XSMALL es el tamaño más pequeño: sobra para ~400.000 filas.
CREATE WAREHOUSE IF NOT EXISTS FLEETLOGIX_WH WITH
    WAREHOUSE_SIZE      = 'XSMALL'
    AUTO_SUSPEND        = 60
    AUTO_RESUME         = TRUE
    INITIALLY_SUSPENDED = TRUE
    MIN_CLUSTER_COUNT   = 1
    MAX_CLUSTER_COUNT   = 3
    SCALING_POLICY      = 'STANDARD'
    COMMENT = 'Warehouse de FleetLogix: XSMALL, auto-suspend y multi-cluster';

CREATE DATABASE IF NOT EXISTS FLEETLOGIX_DW
    COMMENT = 'Data Warehouse de FleetLogix (Proyecto Integrador M2)';

-- "Máquina del tiempo": DATA_RETENTION_TIME_IN_DAYS = 30 en el esquema.
-- Todas las tablas creadas dentro lo heredan: se puede consultar o
-- recuperar cómo estaban los datos en cualquier momento de los últimos 30 días.
CREATE SCHEMA IF NOT EXISTS FLEETLOGIX_DW.ANALYTICS
    DATA_RETENTION_TIME_IN_DAYS = 30
    COMMENT = 'Modelo estrella de entregas';
ALTER SCHEMA FLEETLOGIX_DW.ANALYTICS SET DATA_RETENTION_TIME_IN_DAYS = 30;

USE WAREHOUSE FLEETLOGIX_WH;
USE SCHEMA FLEETLOGIX_DW.ANALYTICS;


-- =====================================================================
-- 2. DIMENSIONES
-- =====================================================================

-- ---------------------------------------------------------------------
-- dim_date: calendario completo (una fila por día).
-- date_key = AAAAMMDD (ej. 20261128). Festivos de Colombia (incluye Ley
-- Emiliani y los que dependen de la Semana Santa). El año fiscal en
-- Colombia coincide con el año calendario.
-- ---------------------------------------------------------------------
CREATE OR REPLACE TABLE dim_date (
    date_key        INT          PRIMARY KEY,
    full_date       DATE         NOT NULL,
    day_of_week     INT,                   -- 1 = lunes ... 7 = domingo
    day_name        VARCHAR(10),
    day_of_month    INT,
    day_of_year     INT,
    week_of_year    INT,                   -- semana ISO
    month_num       INT,
    month_name      VARCHAR(10),
    quarter         INT,
    year            INT,
    is_weekend      BOOLEAN,
    is_holiday      BOOLEAN,
    holiday_name    VARCHAR(100),
    fiscal_quarter  INT,
    fiscal_year     INT
);

-- ---------------------------------------------------------------------
-- dim_time: una fila por minuto del día (1.440 filas).
-- time_key = HHMM (ej. 1430 = 2:30 PM). Turnos de 8 horas:
--   Turno 1 06:00-13:59 | Turno 2 14:00-21:59 | Turno 3 22:00-05:59
-- ---------------------------------------------------------------------
CREATE OR REPLACE TABLE dim_time (
    time_key          INT         PRIMARY KEY,
    hour              INT,
    minute            INT,
    second            INT,
    time_of_day       VARCHAR(20),         -- 'Madrugada', 'Mañana', 'Tarde', 'Noche'
    hour_24           VARCHAR(5),          -- '14:30'
    hour_12           VARCHAR(8),          -- '02:30 PM'
    am_pm             VARCHAR(2),
    is_business_hour  BOOLEAN,             -- 08:00-17:59
    shift             VARCHAR(20)          -- 'Turno 1', 'Turno 2', 'Turno 3'
);

-- ---------------------------------------------------------------------
-- dim_vehicle: SCD tipo 2 (guarda la historia).
-- Si cambia el estado, tipo, capacidad o combustible de un vehículo, el ETL
-- cierra la fila vigente (valid_to, is_current = FALSE) y crea una nueva.
-- age_months y last_maintenance_date se sobrescriben (SCD tipo 1).
-- ---------------------------------------------------------------------
CREATE OR REPLACE TABLE dim_vehicle (
    vehicle_key            INT IDENTITY(1,1) PRIMARY KEY,   -- llave sustituta
    vehicle_id             INT          NOT NULL,           -- llave natural (PostgreSQL)
    license_plate          VARCHAR(20),
    vehicle_type           VARCHAR(50),
    capacity_kg            DECIMAL(10,2),
    fuel_type              VARCHAR(20),
    acquisition_date       DATE,
    age_months             INT,
    status                 VARCHAR(20),
    last_maintenance_date  DATE,
    valid_from             DATE         NOT NULL,
    valid_to               DATE         NOT NULL,
    is_current             BOOLEAN      NOT NULL
);

-- ---------------------------------------------------------------------
-- dim_driver: SCD tipo 2 sobre estado y licencia (número y vencimiento).
-- performance_category se calcula con el % de entregas a tiempo del
-- conductor (tercios: 'Alto', 'Medio', 'Bajo'; 'Sin datos' si no tiene
-- entregas) y se sobrescribe en cada carga (SCD tipo 1).
-- ---------------------------------------------------------------------
CREATE OR REPLACE TABLE dim_driver (
    driver_key            INT IDENTITY(1,1) PRIMARY KEY,
    driver_id             INT          NOT NULL,
    employee_code         VARCHAR(20),
    full_name             VARCHAR(200),
    license_number        VARCHAR(50),
    license_expiry        DATE,
    phone                 VARCHAR(20),
    hire_date             DATE,
    experience_months     INT,
    status                VARCHAR(20),
    on_time_pct           DECIMAL(5,2),
    performance_category  VARCHAR(20),     -- 'Alto', 'Medio', 'Bajo', 'Sin datos'
    valid_from            DATE         NOT NULL,
    valid_to              DATE         NOT NULL,
    is_current            BOOLEAN      NOT NULL
);

-- ---------------------------------------------------------------------
-- dim_route: SCD tipo 1 (se sobrescribe).
--   difficulty_level por duración estimada: < 4 h Fácil, 4-8 h Medio, > 8 h Difícil
--   route_type por región: 'Regional Andina' (Bogotá, Medellín, Cali),
--   'Regional Caribe' (Barranquilla, Cartagena) o 'Nacional' (cruza regiones).
--   Todas las rutas son entre ciudades, por eso la clasificación
--   Urbana/Interurbana/Rural de la plantilla no aplica.
-- ---------------------------------------------------------------------
CREATE OR REPLACE TABLE dim_route (
    route_key                 INT IDENTITY(1,1) PRIMARY KEY,
    route_id                  INT          NOT NULL,
    route_code                VARCHAR(20),
    origin_city               VARCHAR(100),
    destination_city          VARCHAR(100),
    distance_km               DECIMAL(10,2),
    estimated_duration_hours  DECIMAL(5,2),
    toll_cost                 DECIMAL(10,2),
    difficulty_level          VARCHAR(20),
    route_type                VARCHAR(20)
);

-- ---------------------------------------------------------------------
-- dim_customer: SCD tipo 1. La llave natural es customer_name.
--   customer_type: 'Empresa' si el nombre tiene S.A.S., Ltda., S.A., etc.;
--   'Individual' en otro caso (en los datos sintéticos todos son personas).
--   city: ciudad donde más entregas recibe.
--   customer_category por número de entregas: 20% superior 'Premium',
--   20% inferior 'Ocasional', el resto 'Regular'.
-- ---------------------------------------------------------------------
CREATE OR REPLACE TABLE dim_customer (
    customer_key         INT IDENTITY(1,1) PRIMARY KEY,
    customer_name        VARCHAR(200) NOT NULL UNIQUE,
    customer_type        VARCHAR(50),
    city                 VARCHAR(100),
    first_delivery_date  DATE,
    total_deliveries     INT,
    customer_category    VARCHAR(20)
);


-- =====================================================================
-- 3. TABLA DE HECHOS
-- =====================================================================
-- Medidas por entrega. Las medidas que son del VIAJE (distancia, combustible,
-- costo) se reparten en partes iguales entre las entregas del viaje, para
-- que al sumar la tabla de hechos el total coincida con los viajes reales.
--   date_key               = día en que se entregó
--   delivery_time_minutes  = minutos desde la salida del viaje hasta la entrega
--   delay_minutes          = minutos de retraso frente a la hora programada (0 si llegó antes)
--   is_on_time             = entregada a más tardar 30 min después de la hora
--                            programada (mismo criterio de la Query 8 del Avance 2)
-- ---------------------------------------------------------------------
CREATE OR REPLACE TABLE fact_deliveries (
    -- Llaves
    delivery_key                   INT IDENTITY(1,1) PRIMARY KEY,
    date_key                       INT REFERENCES dim_date(date_key),
    scheduled_time_key             INT REFERENCES dim_time(time_key),
    delivered_time_key             INT REFERENCES dim_time(time_key),
    vehicle_key                    INT REFERENCES dim_vehicle(vehicle_key),
    driver_key                     INT REFERENCES dim_driver(driver_key),
    route_key                      INT REFERENCES dim_route(route_key),
    customer_key                   INT REFERENCES dim_customer(customer_key),

    -- Dimensiones degeneradas (identificadores sin tabla propia)
    delivery_id                    INT NOT NULL,
    trip_id                        INT NOT NULL,
    tracking_number                VARCHAR(50),

    -- Métricas
    package_weight_kg              DECIMAL(10,2),
    distance_km                    DECIMAL(10,2),   -- parte del viaje asignada a la entrega
    fuel_consumed_liters           DECIMAL(10,2),   -- parte del viaje asignada a la entrega
    delivery_time_minutes          INT,
    delay_minutes                  INT,

    -- Métricas calculadas
    deliveries_per_hour            DECIMAL(5,2),    -- entregas del viaje / horas del viaje
    fuel_efficiency_km_per_liter   DECIMAL(5,2),    -- km del viaje / litros del viaje
    cost_per_delivery              DECIMAL(10,2),   -- (combustible + peajes) / entregas del viaje, COP
    revenue_per_delivery           DECIMAL(10,2),   -- 20.000 + 500 por kg, COP (supuesto)

    -- Indicadores
    is_on_time                     BOOLEAN,
    is_damaged                     BOOLEAN,         -- la fuente no registra daños: FALSE
    has_signature                  BOOLEAN,
    delivery_status                VARCHAR(20),

    -- Auditoría
    etl_batch_id                   BIGINT,
    etl_timestamp                  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);


-- =====================================================================
-- 4. TOTALES DIARIOS Y BITÁCORA DEL ETL
-- =====================================================================

-- Totales por día pre-calculados para reportes rápidos (los llena el ETL).
CREATE OR REPLACE TABLE agg_daily_deliveries (
    date_key               INT PRIMARY KEY REFERENCES dim_date(date_key),
    total_deliveries       INT,
    on_time_deliveries     INT,
    on_time_pct            DECIMAL(5,2),
    avg_delay_minutes      DECIMAL(10,2),
    total_weight_kg        DECIMAL(14,2),
    total_distance_km      DECIMAL(14,2),
    total_fuel_liters      DECIMAL(14,2),
    total_cost             DECIMAL(16,2),
    total_revenue          DECIMAL(16,2),
    active_vehicles        INT,
    active_drivers         INT,
    etl_batch_id           BIGINT,
    updated_at             TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Una fila por ejecución del ETL. metrics es JSON (tipo VARIANT):
-- registros extraídos, rechazados por motivo, cargados por tabla, etc.
CREATE OR REPLACE TABLE etl_batch_log (
    batch_id        BIGINT PRIMARY KEY,
    mode            VARCHAR(20),           -- 'completa' o 'diaria'
    status          VARCHAR(20),           -- 'OK' o 'ERROR'
    started_at      TIMESTAMP_NTZ,
    finished_at     TIMESTAMP_NTZ,
    rows_extracted  INT,
    rows_rejected   INT,
    rows_loaded     INT,
    watermark_to    TIMESTAMP_NTZ,         -- entrega más reciente cargada
    metrics         VARIANT
);


-- =====================================================================
-- 5. VISTAS SEGURAS POR ROL
-- =====================================================================
-- Una SECURE VIEW oculta su definición y no deja ver las tablas de abajo:
-- quien solo tiene permiso sobre la vista no puede consultar fact_deliveries.

-- Ventas: solo información comercial (clientes, pesos, ingresos y
-- cumplimiento). No ve costos, conductores, vehículos ni combustible.
CREATE OR REPLACE SECURE VIEW v_sales_deliveries AS
SELECT
    d.full_date,
    d.year,
    d.month_name,
    c.customer_name,
    c.customer_type,
    c.customer_category,
    c.city                  AS customer_city,
    r.destination_city,
    f.tracking_number,
    f.package_weight_kg,
    f.delivery_status,
    f.is_on_time,
    f.revenue_per_delivery
FROM fact_deliveries f
JOIN dim_date d     ON f.date_key = d.date_key
JOIN dim_customer c ON f.customer_key = c.customer_key
JOIN dim_route r    ON f.route_key = r.route_key;

-- Operaciones: todo el detalle operativo.
CREATE OR REPLACE SECURE VIEW v_operations_deliveries AS
SELECT
    d.full_date,
    d.day_name,
    d.is_holiday,
    t.hour_24               AS hora_programada,
    t.shift                 AS turno,
    v.license_plate,
    v.vehicle_type,
    dr.full_name            AS conductor,
    dr.performance_category AS desempeno_conductor,
    r.route_code,
    r.origin_city,
    r.destination_city,
    c.customer_name,
    f.tracking_number,
    f.package_weight_kg,
    f.distance_km,
    f.fuel_consumed_liters,
    f.delivery_time_minutes,
    f.delay_minutes,
    f.is_on_time,
    f.deliveries_per_hour,
    f.fuel_efficiency_km_per_liter,
    f.cost_per_delivery,
    f.revenue_per_delivery
FROM fact_deliveries f
JOIN dim_date d      ON f.date_key = d.date_key
JOIN dim_time t      ON f.scheduled_time_key = t.time_key
JOIN dim_vehicle v   ON f.vehicle_key = v.vehicle_key
JOIN dim_driver dr   ON f.driver_key = dr.driver_key
JOIN dim_route r     ON f.route_key = r.route_key
JOIN dim_customer c  ON f.customer_key = c.customer_key;


-- =====================================================================
-- 6. ROLES Y PERMISOS
-- =====================================================================
-- Crear roles y dar permisos es tarea de administración: ACCOUNTADMIN.
USE ROLE ACCOUNTADMIN;

CREATE ROLE IF NOT EXISTS SALES_ANALYST
    COMMENT = 'Analistas de ventas: solo v_sales_deliveries';
CREATE ROLE IF NOT EXISTS OPERATIONS_ANALYST
    COMMENT = 'Analistas de operaciones: solo v_operations_deliveries';

-- Buena práctica: los roles nuevos cuelgan de SYSADMIN.
GRANT ROLE SALES_ANALYST      TO ROLE SYSADMIN;
GRANT ROLE OPERATIONS_ANALYST TO ROLE SYSADMIN;

-- Para leer una vista, un rol necesita usar el warehouse, entrar a la base
-- y al esquema, y tener SELECT sobre la vista. Nada sobre las tablas.
GRANT USAGE ON WAREHOUSE FLEETLOGIX_WH                     TO ROLE SALES_ANALYST;
GRANT USAGE ON DATABASE  FLEETLOGIX_DW                     TO ROLE SALES_ANALYST;
GRANT USAGE ON SCHEMA    FLEETLOGIX_DW.ANALYTICS           TO ROLE SALES_ANALYST;
GRANT SELECT ON VIEW FLEETLOGIX_DW.ANALYTICS.v_sales_deliveries TO ROLE SALES_ANALYST;

GRANT USAGE ON WAREHOUSE FLEETLOGIX_WH                     TO ROLE OPERATIONS_ANALYST;
GRANT USAGE ON DATABASE  FLEETLOGIX_DW                     TO ROLE OPERATIONS_ANALYST;
GRANT USAGE ON SCHEMA    FLEETLOGIX_DW.ANALYTICS           TO ROLE OPERATIONS_ANALYST;
GRANT SELECT ON VIEW FLEETLOGIX_DW.ANALYTICS.v_operations_deliveries TO ROLE OPERATIONS_ANALYST;

-- Asignar ambos roles a tu propio usuario para poder probarlos.
SET mi_usuario = CURRENT_USER();
GRANT ROLE SALES_ANALYST      TO USER IDENTIFIER($mi_usuario);
GRANT ROLE OPERATIONS_ANALYST TO USER IDENTIFIER($mi_usuario);

USE ROLE SYSADMIN;


-- =====================================================================
-- 7. VERIFICACIÓN DE LA ESTRUCTURA (antes de cargar datos)
-- =====================================================================
-- Debe listar 9 tablas con retention_time = 30.
SHOW TABLES IN SCHEMA FLEETLOGIX_DW.ANALYTICS;

-- Debe listar las 2 vistas con is_secure = true.
SHOW VIEWS IN SCHEMA FLEETLOGIX_DW.ANALYTICS;

-- Debe mostrar max_cluster_count = 3 y auto_suspend = 60.
SHOW WAREHOUSES LIKE 'FLEETLOGIX_WH';


-- =====================================================================
-- 8. PRUEBAS DESPUÉS DE LA CARGA (correr una por una, Ctrl+Enter)
-- =====================================================================
/*
-- a) Conteos del modelo estrella
SELECT 'fact_deliveries' AS tabla, COUNT(*) AS filas FROM fact_deliveries
UNION ALL SELECT 'dim_date',      COUNT(*) FROM dim_date
UNION ALL SELECT 'dim_time',      COUNT(*) FROM dim_time
UNION ALL SELECT 'dim_vehicle',   COUNT(*) FROM dim_vehicle
UNION ALL SELECT 'dim_driver',    COUNT(*) FROM dim_driver
UNION ALL SELECT 'dim_route',     COUNT(*) FROM dim_route
UNION ALL SELECT 'dim_customer',  COUNT(*) FROM dim_customer
UNION ALL SELECT 'agg_daily_deliveries', COUNT(*) FROM agg_daily_deliveries;

-- b) Historial de cargas del ETL (la columna metrics es JSON)
SELECT batch_id, mode, status, rows_extracted, rows_rejected, rows_loaded,
       watermark_to, metrics:rechazados_por_motivo AS rechazados
FROM etl_batch_log ORDER BY batch_id DESC;

-- c) Vista segura de ventas
-- Snowsight activa por defecto los roles secundarios (ALL): el usuario suma
-- en silencio los permisos de sus otros roles (SYSADMIN, ACCOUNTADMIN) y la
-- prueba no fallaría. Se apagan para ver solo lo que tiene SALES_ANALYST.
USE SECONDARY ROLES NONE;
USE ROLE SALES_ANALYST;
SELECT * FROM v_sales_deliveries LIMIT 10;
SELECT COUNT(*) FROM fact_deliveries;   -- debe FALLAR: ventas no ve la tabla
USE ROLE SYSADMIN;
USE SECONDARY ROLES ALL;

-- d) Time Travel: la tabla como estaba hace 10 minutos
SELECT COUNT(*) FROM fact_deliveries AT(OFFSET => -60 * 10);

-- e) Time Travel: recuperar una tabla borrada por error
DROP TABLE agg_daily_deliveries;
UNDROP TABLE agg_daily_deliveries;
*/
