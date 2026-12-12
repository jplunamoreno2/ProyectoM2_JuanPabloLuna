-- =====================================================
-- FLEETLOGIX - AVANCE 2: 8 CONSULTAS SQL SELECCIONADAS
-- Proyecto Integrador M2 - Juan Pablo Luna
-- =====================================================
--
-- Selección (según la presentación del PI):
--   Obligatorias ........ 1, 2, 3, 4, 5 y 9
--   Una de 6 / 7 / 8 .... 8  (funciones de fecha sobre deliveries, la tabla más grande)
--   Una de 10 / 11 / 12 . 10 (CTE + 4 tablas + funciones de ventana RANK)
-- =====================================================


-- =====================================================
-- QUERIES BÁSICAS
-- =====================================================

-- @query 1
-- Query 1: Contar vehículos por tipo
-- Problema de negocio: Conocer la composición de la flota
SELECT
    vehicle_type,
    COUNT(*) AS cantidad
FROM vehicles
GROUP BY vehicle_type
ORDER BY cantidad DESC;


-- @query 2
-- Query 2: Listar conductores con licencia próxima a vencer
-- Problema de negocio: Prevenir problemas legales por licencias vencidas
-- (incluye las licencias ya vencidas y las que vencen en los próximos 30 días)
SELECT
    first_name,
    last_name,
    license_number,
    license_expiry
FROM drivers
WHERE license_expiry < CURRENT_DATE + INTERVAL '30 days'
ORDER BY license_expiry;


-- @query 3
-- Query 3: Total de viajes por estado
-- Problema de negocio: Monitorear operaciones en curso
SELECT
    status,
    COUNT(*) AS total_viajes
FROM trips
GROUP BY status;


-- =====================================================
-- QUERIES INTERMEDIAS
-- =====================================================

-- @query 4
-- Query 4: Total de entregas por ciudad destino en los últimos 2 meses
-- Problema de negocio: Identificar demanda por ciudad para planificación de recursos
SELECT
    r.destination_city,
    COUNT(DISTINCT t.trip_id) AS total_viajes,
    COUNT(d.delivery_id) AS total_entregas,
    SUM(d.package_weight_kg) AS peso_total_kg
FROM routes r
INNER JOIN trips t ON r.route_id = t.route_id
INNER JOIN deliveries d ON t.trip_id = d.trip_id
WHERE t.departure_datetime >= CURRENT_DATE - INTERVAL '60 days'
GROUP BY r.destination_city
ORDER BY total_entregas DESC;


-- @query 5
-- Query 5: Conductores activos con cantidad de viajes completados
-- Problema de negocio: Evaluar carga de trabajo por conductor
SELECT
    d.driver_id,
    d.first_name || ' ' || d.last_name AS nombre_completo,
    d.license_expiry,
    COUNT(t.trip_id) AS viajes_totales,
    SUM(CASE WHEN t.status = 'completed' THEN 1 ELSE 0 END) AS viajes_completados
FROM drivers d
LEFT JOIN trips t ON d.driver_id = t.driver_id
WHERE d.status = 'active'
GROUP BY d.driver_id, d.first_name, d.last_name, d.license_expiry
HAVING COUNT(t.trip_id) > 0
ORDER BY viajes_completados DESC;


-- @query 8
-- Query 8: Análisis de entregas retrasadas por día de la semana
-- Problema de negocio: Identificar patrones de retraso para mejorar planificación
-- (retraso = entregada más de 30 minutos después de la hora programada; últimos 90 días)
SELECT
    TO_CHAR(d.scheduled_datetime, 'Day') AS dia_semana,
    EXTRACT(DOW FROM d.scheduled_datetime) AS num_dia,
    COUNT(*) AS total_entregas,
    COUNT(CASE
        WHEN d.delivered_datetime > d.scheduled_datetime + INTERVAL '30 minutes'
        THEN 1
    END) AS entregas_retrasadas,
    ROUND(100.0 * COUNT(CASE
        WHEN d.delivered_datetime > d.scheduled_datetime + INTERVAL '30 minutes'
        THEN 1
    END) / COUNT(*), 2) AS porcentaje_retrasos,
    AVG(EXTRACT(EPOCH FROM (d.delivered_datetime - d.scheduled_datetime)) / 60) AS minutos_promedio_diferencia
FROM deliveries d
WHERE d.delivery_status = 'delivered'
    AND d.scheduled_datetime >= CURRENT_DATE - INTERVAL '90 days'
GROUP BY dia_semana, num_dia
ORDER BY num_dia;


-- =====================================================
-- QUERIES COMPLEJAS
-- =====================================================

-- @query 9
-- Query 9: Costo de mantenimiento por kilómetro recorrido (versión reescrita)
-- Decidí reescribirla: la versión de la plantilla (ver el ANEXO al final)
-- une trips y maintenance en el mismo paso y multiplica las filas, lo que
-- infla los kilómetros hasta 33 veces.
-- Problema de negocio: Evaluar costo-beneficio de cada tipo de vehículo
-- Cada métrica se agrega por vehículo en su propia CTE y después se une,
-- para no multiplicar filas entre trips y maintenance.
WITH viajes_por_vehiculo AS (
    SELECT
        t.vehicle_id,
        COUNT(*) AS total_viajes,
        SUM(r.distance_km) AS km_totales
    FROM trips t
    INNER JOIN routes r ON t.route_id = r.route_id
    WHERE t.status = 'completed'
    GROUP BY t.vehicle_id
),
mantenimiento_por_vehiculo AS (
    SELECT
        m.vehicle_id,
        COUNT(*) AS cantidad_mantenimientos,
        SUM(m.cost) AS costo_mantenimiento_total
    FROM maintenance m
    GROUP BY m.vehicle_id
),
vehicle_metrics AS (
    SELECT
        v.vehicle_id,
        v.vehicle_type,
        v.license_plate,
        vv.total_viajes,
        vv.km_totales,
        mv.costo_mantenimiento_total,
        mv.cantidad_mantenimientos
    FROM vehicles v
    INNER JOIN viajes_por_vehiculo vv ON v.vehicle_id = vv.vehicle_id
    LEFT JOIN mantenimiento_por_vehiculo mv ON v.vehicle_id = mv.vehicle_id
)
SELECT
    vehicle_type,
    COUNT(vehicle_id) AS cantidad_vehiculos,
    SUM(total_viajes) AS viajes_totales,
    SUM(km_totales) AS kilometros_totales,
    SUM(costo_mantenimiento_total) AS costo_total_mantenimiento,
    ROUND(SUM(costo_mantenimiento_total) / NULLIF(SUM(km_totales), 0), 2) AS costo_por_km,
    ROUND(AVG(costo_mantenimiento_total / NULLIF(cantidad_mantenimientos, 0)), 2) AS costo_promedio_por_mantenimiento
FROM vehicle_metrics
WHERE km_totales > 0 AND costo_mantenimiento_total > 0
GROUP BY vehicle_type
ORDER BY costo_por_km DESC;


-- @query 10
-- Query 10: Ranking de conductores por eficiencia usando Window Functions
-- Problema de negocio: Identificar top performers para incentivos
-- (últimos 3 meses, conductores con 20 viajes o más)
WITH conductor_metricas AS (
    SELECT
        d.driver_id,
        d.first_name || ' ' || d.last_name AS nombre,
        COUNT(DISTINCT t.trip_id) AS viajes,
        COUNT(DISTINCT del.delivery_id) AS entregas,
        AVG(t.fuel_consumed_liters / NULLIF(r.distance_km, 0)) * 100 AS consumo_100km,
        COUNT(CASE WHEN del.delivered_datetime <= del.scheduled_datetime THEN 1 END)::NUMERIC /
            NULLIF(COUNT(del.delivery_id), 0) * 100 AS puntualidad_pct
    FROM drivers d
    JOIN trips t ON d.driver_id = t.driver_id
    JOIN routes r ON t.route_id = r.route_id
    LEFT JOIN deliveries del ON t.trip_id = del.trip_id
    WHERE t.departure_datetime >= CURRENT_DATE - INTERVAL '3 months'
    GROUP BY d.driver_id, d.first_name, d.last_name
    HAVING COUNT(DISTINCT t.trip_id) >= 20
)
SELECT
    nombre,
    viajes,
    entregas,
    ROUND(consumo_100km, 2) AS consumo_100km,
    ROUND(puntualidad_pct, 2) AS puntualidad_pct,
    RANK() OVER (ORDER BY puntualidad_pct DESC) AS rank_puntualidad,
    RANK() OVER (ORDER BY consumo_100km ASC) AS rank_eficiencia,
    RANK() OVER (ORDER BY entregas DESC) AS rank_productividad,
    (RANK() OVER (ORDER BY puntualidad_pct DESC) +
     RANK() OVER (ORDER BY consumo_100km ASC) +
     RANK() OVER (ORDER BY entregas DESC)) / 3.0 AS score_promedio
FROM conductor_metricas
ORDER BY score_promedio ASC
LIMIT 20;


-- =====================================================
-- ANEXO: Query 9 tal como viene en la plantilla del curso
-- La dejo solo para comparar sus resultados con mi versión.
-- No se usa en la medición de tiempos.
-- =====================================================

-- @query 9_original solo_resultados
-- Query 9 (versión de la plantilla): Costo de mantenimiento por kilómetro recorrido
WITH vehicle_metrics AS (
    SELECT
        v.vehicle_id,
        v.vehicle_type,
        v.license_plate,
        COUNT(DISTINCT t.trip_id) AS total_viajes,
        SUM(r.distance_km) AS km_totales,
        SUM(m.cost) AS costo_mantenimiento_total,
        COUNT(DISTINCT m.maintenance_id) AS cantidad_mantenimientos
    FROM vehicles v
    LEFT JOIN trips t ON v.vehicle_id = t.vehicle_id
    LEFT JOIN routes r ON t.route_id = r.route_id
    LEFT JOIN maintenance m ON v.vehicle_id = m.vehicle_id
    WHERE t.status = 'completed'
    GROUP BY v.vehicle_id, v.vehicle_type, v.license_plate
)
SELECT
    vehicle_type,
    COUNT(vehicle_id) AS cantidad_vehiculos,
    SUM(total_viajes) AS viajes_totales,
    SUM(km_totales) AS kilometros_totales,
    SUM(costo_mantenimiento_total) AS costo_total_mantenimiento,
    ROUND(SUM(costo_mantenimiento_total) / NULLIF(SUM(km_totales), 0), 2) AS costo_por_km,
    ROUND(AVG(costo_mantenimiento_total / NULLIF(cantidad_mantenimientos, 0)), 2) AS costo_promedio_por_mantenimiento
FROM vehicle_metrics
WHERE km_totales > 0 AND costo_mantenimiento_total > 0
GROUP BY vehicle_type
ORDER BY costo_por_km DESC;
