-- =====================================================
-- FLEETLOGIX - AVANCE 2: ÍNDICES DE OPTIMIZACIÓN
-- Proyecto Integrador M2 - Juan Pablo Luna
-- =====================================================
--
-- Cómo se diseñaron:
--   Se corrió 02_queries_benchmark.py en fase "antes" y se leyeron los planes
--   de ejecución (4. Evidencias/avance_2/planes/antes/).
--   Cada índice ataca algo concreto que se vio en esos planes.
--
-- Línea base (mediana de 5 ejecuciones, 6-dic-2026):
--   Q1 0,1 ms | Q2 0,1 ms | Q3 27,9 ms | Q4 98,2 ms | Q5 33,0 ms
--   Q8 96,0 ms | Q9 34,8 ms | Q10 110,5 ms | Total 400,8 ms
--
-- Lo que mostraron los planes:
--   * Q4, Q8 y Q10 leen la tabla deliveries completa (400.000 filas,
--     7.292 páginas) con un Seq Scan, aunque solo necesitan entre el 7% y
--     el 11% de las filas. Son las tres consultas más lentas.
--   * deliveries.trip_id es llave foránea pero no tiene índice. PostgreSQL
--     no crea índices para las llaves foráneas automáticamente.
--   * Q3, Q5 y Q9 recorren casi toda la tabla trips porque agregan sobre
--     todos los viajes. Ahí un índice ayuda poco: el costo está en agrupar,
--     no en buscar.
--   * Q1 y Q2 consultan tablas de 200 y 400 filas: ya tardan 0,1 ms y un
--     índice no puede mejorarlas.
--
-- Por qué no usé los 5 índices de la plantilla (A2-03_optimization_indexes.sql):
--   * idx_trips_composite_joins es parcial (WHERE status = 'completed') y
--     Q4, Q5 y Q10 no filtran ese estado; además pone la fecha de salida de
--     cuarta columna. Lo reemplacé por los índices 3 y 5.
--   * idx_deliveries_scheduled_datetime no guarda delivered_datetime, que la
--     Q8 necesita. Lo ajusté en el índice 2.
--   * idx_maintenance_vehicle_cost, idx_drivers_status_license e
--     idx_routes_metrics van sobre tablas de 5.000, 400 y 50 filas que se
--     leen completas en menos de 0,2 ms. No los creé.
--   El detalle está en la sección 6.5 del Manual de consultas SQL.
--
-- Todos los índices empiezan por idx_pi_ (pi = proyecto integrador) para
-- distinguirlos de los del esquema base. El script de medición los borra
-- automáticamente cuando se corre la fase "antes".
--
-- Cómo ejecutarlo en DBeaver: abrir este archivo y presionar Alt+X
-- (Ejecutar script). Tarda unos segundos.
-- =====================================================


-- =====================================================
-- ÍNDICE 1: entregas por viaje (cubriente)
-- =====================================================
-- Consultas beneficiadas: Q4 y Q10.
-- Problema: para unir trips con deliveries, PostgreSQL lee las 400.000
--   entregas y arma una tabla hash, aunque Q4 solo usa ~28.000 (viajes de
--   los últimos 60 días) y Q10 ~45.000 (últimos 3 meses).
-- Solución: índice por trip_id, la llave foránea. Así, por cada viaje
--   filtrado, busca directamente sus entregas.
--   INCLUDE agrega las columnas que leen Q4 y Q10 (peso, fechas). Con eso
--   PostgreSQL responde solo con el índice, sin ir a la tabla
--   (Index Only Scan).
CREATE INDEX IF NOT EXISTS idx_pi_deliveries_trip_cover
    ON deliveries (trip_id)
    INCLUDE (delivery_id, package_weight_kg, scheduled_datetime, delivered_datetime);


-- =====================================================
-- ÍNDICE 2: entregas realizadas por fecha programada (parcial)
-- =====================================================
-- Consulta beneficiada: Q8.
-- Problema: Q8 lee las 400.000 entregas y descarta 355.000 por el filtro
--   (delivery_status = 'delivered' y últimos 90 días). Se queda con ~45.000.
-- Solución: índice por scheduled_datetime que solo guarda las entregas con
--   estado 'delivered' (WHERE ... = índice parcial, más pequeño).
--   INCLUDE (delivered_datetime) trae la otra columna que necesita el
--   cálculo del retraso, para que tampoco tenga que ir a la tabla.
CREATE INDEX IF NOT EXISTS idx_pi_deliveries_delivered_sched
    ON deliveries (scheduled_datetime)
    INCLUDE (delivered_datetime)
    WHERE delivery_status = 'delivered';


-- =====================================================
-- ÍNDICE 3: viajes por fecha de salida (cubriente)
-- =====================================================
-- Consultas beneficiadas: Q10 (y Q4 si el planificador lo prefiere).
-- Problema: el índice base idx_trips_departure encuentra los viajes por
--   fecha, pero después PostgreSQL tiene que ir a la tabla trips a buscar
--   route_id, driver_id y el combustible de cada uno.
-- Solución: el mismo orden por fecha, pero con esas columnas incluidas,
--   para resolver la parte de trips solo con el índice.
CREATE INDEX IF NOT EXISTS idx_pi_trips_departure_cover
    ON trips (departure_datetime)
    INCLUDE (trip_id, route_id, driver_id, fuel_consumed_liters);


-- =====================================================
-- ÍNDICE 4: viajes por estado
-- =====================================================
-- Consulta beneficiada: Q3.
-- Problema: para contar viajes por estado lee las 100.000 filas completas
--   de trips (1.031 páginas) y las agrupa con una tabla hash.
-- Solución: un índice solo con la columna status es mucho más pequeño que
--   la tabla y ya viene ordenado por estado, así que el conteo se hace
--   leyendo el índice en orden.
CREATE INDEX IF NOT EXISTS idx_pi_trips_status
    ON trips (status);


-- =====================================================
-- ÍNDICE 5: viajes completados por vehículo (parcial, cubriente)
-- =====================================================
-- Consulta beneficiada: Q9.
-- Problema: Q9 recorre todos los viajes completados para sumar kilómetros
--   por vehículo.
-- Solución: índice ordenado por vehículo, solo con los viajes 'completed',
--   que incluye route_id (lo único que necesita para buscar la distancia).
-- Resultado: PostgreSQL sí lo usa (Index Only Scan), pero la Q9 solo
--   mejora 12,5%: necesita 99.999 de los 100.000 viajes, y cuando una
--   consulta lee casi toda la tabla el costo está en agrupar, no en buscar.
CREATE INDEX IF NOT EXISTS idx_pi_trips_vehicle_completed
    ON trips (vehicle_id)
    INCLUDE (route_id)
    WHERE status = 'completed';


-- =====================================================
-- MANTENIMIENTO
-- =====================================================
-- VACUUM actualiza el "mapa de visibilidad", que PostgreSQL necesita para
-- poder hacer Index Only Scan. ANALYZE actualiza las estadísticas que usa
-- el planificador para decidir si usar o no un índice.
VACUUM ANALYZE trips;
VACUUM ANALYZE deliveries;


-- =====================================================
-- VERIFICACIÓN: índices creados y su tamaño
-- =====================================================
SELECT
    tablename AS tabla,
    indexname AS indice,
    pg_size_pretty(pg_relation_size((quote_ident(schemaname) || '.' || quote_ident(indexname))::regclass)) AS tamano,
    indexdef AS definicion
FROM pg_indexes
WHERE schemaname = 'public'
    AND indexname LIKE 'idx_pi_%'
ORDER BY tablename, indexname;
