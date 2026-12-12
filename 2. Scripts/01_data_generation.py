"""
FleetLogix - Avance 1: Generación de datos sintéticos
=====================================================

Puebla las 6 tablas del modelo relacional de FleetLogix (505.650 registros)
respetando la integridad referencial y las reglas de negocio:

    vehicles      200
    drivers       400
    routes         50
    trips     100.000
    deliveries 400.000
    maintenance 5.000

Reglas de negocio que garantiza el script (y que verifica al final en
``validate_data_quality``):

* Un conductor solo viaja después de su ``hire_date`` y con la licencia vigente.
* Un vehículo solo viaja después de su ``acquisition_date``.
* Ni un vehículo ni un conductor tienen dos viajes al mismo tiempo
  (el vehículo descansa 1 h y el conductor 8 h entre viajes).
* Las motocicletas solo hacen rutas cortas (<= 200 km).
* El peso del viaje nunca supera la capacidad del vehículo y la suma de los
  paquetes nunca supera el peso del viaje.
* Las entregas ocurren en la ciudad destino, entre la salida y la llegada del
  viaje (nunca antes de la salida).
* Los viajes que aún no han llegado quedan ``in_progress`` sin ``arrival``.
* Los mantenimientos caen dentro de la vida del vehículo, nunca en el futuro.

Uso:
    1. Crear la base ``fleetlogix`` y ejecutar ``4. Evidencias/scripts_apoyo/00_fleetlogix_db_schema.sql``.
    2. pip install -r requirements.txt
    3. Copiar ``.env.example`` como ``.env`` (en la raíz del proyecto) y poner
       ahí la contraseña de PostgreSQL. El archivo ``.env`` no se sube a GitHub.
    4. python "2. Scripts/01_data_generation.py"

El log (``data_generation.log``) y el resumen (``generation_summary.json``)
se guardan en ``4. Evidencias/avance_1/``.
"""

import json
import logging
import os
import random
from datetime import date, datetime, time, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg2
from faker import Faker
from psycopg2.extras import execute_values
from tqdm import tqdm


# =====================================================
# CONFIGURACIÓN
# =====================================================

SCRIPT_DIR = Path(__file__).resolve().parent


def _load_env_file():
    """
    Leer el archivo ``.env`` (formato CLAVE=valor) de la carpeta del script o
    de alguna carpeta superior y cargarlo como variables de entorno.
    Así la contraseña no queda escrita en el código.
    """
    for folder in (SCRIPT_DIR, *SCRIPT_DIR.parents):
        env_file = folder / '.env'
        if env_file.is_file():
            for line in env_file.read_text(encoding='utf-8').splitlines():
                line = line.strip()
                if line and not line.startswith('#') and '=' in line:
                    key, value = line.split('=', 1)
                    os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))
            return env_file
    return None


_load_env_file()

DB_CONFIG = {
    'host': os.getenv('FLEETLOGIX_DB_HOST', 'localhost'),
    'database': os.getenv('FLEETLOGIX_DB_NAME', 'fleetlogix'),
    'user': os.getenv('FLEETLOGIX_DB_USER', 'postgres'),
    'password': os.getenv('FLEETLOGIX_DB_PASSWORD', 'your_password'),  # se define en .env
    'port': int(os.getenv('FLEETLOGIX_DB_PORT', '5432')),
}

# Volumen objetivo por tabla
TARGET_COUNTS = {
    'vehicles': 200,
    'drivers': 400,
    'routes': 50,
    'trips': 100_000,
    'deliveries': 400_000,
    'maintenance': 5_000,
}

# Si es True, vacía las tablas antes de insertar (permite volver a ejecutar
# el script sin errores de UNIQUE y reinicia los SERIAL en 1).
RESET_BEFORE_INSERT = True

SEED = 42
OPERATION_DAYS = 730            # 2 años de historia de viajes
MOTO_MAX_DISTANCE_KM = 200      # las motos solo hacen rutas cortas
VEHICLE_TURNAROUND_H = 1        # descanso mínimo del vehículo entre viajes
DRIVER_REST_H = 8               # descanso mínimo del conductor entre viajes
OUT_OF_SERVICE_DAYS = 15        # vehículos en 'maintenance' dejaron de viajar hace 15 días

# Fecha de referencia única para toda la ejecución
NOW = datetime.now().replace(second=0, microsecond=0)

# Tipos de vehículo: capacidad (kg), combustible, probabilidad, consumo (L/km)
# y factor de costo de mantenimiento.
VEHICLE_TYPES = {
    'Camión Grande':  {'capacity': 5000, 'fuel': 'diesel',   'prob': 0.3, 'l_per_km': (0.30, 0.40), 'maint_factor': 1.5},
    'Camión Mediano': {'capacity': 3000, 'fuel': 'diesel',   'prob': 0.3, 'l_per_km': (0.20, 0.28), 'maint_factor': 1.2},
    'Van':            {'capacity': 1500, 'fuel': 'gasolina', 'prob': 0.3, 'l_per_km': (0.10, 0.14), 'maint_factor': 1.0},
    'Motocicleta':    {'capacity': 50,   'fuel': 'gasolina', 'prob': 0.1, 'l_per_km': (0.03, 0.05), 'maint_factor': 0.4},
}

# Tipo de mantenimiento: costo base (COP) y días hasta el próximo
MAINTENANCE_TYPES = [
    ('Cambio de aceite', 150000, 30),
    ('Revisión de frenos', 250000, 60),
    ('Cambio de llantas', 450000, 90),
    ('Mantenimiento general', 350000, 45),
    ('Revisión de motor', 500000, 60),
    ('Alineación y balanceo', 180000, 30),
]


# =====================================================
# RUTAS DE SALIDA Y LOGGING
# =====================================================

def _find_output_dir():
    """
    Ubicar ``4. Evidencias/avance_1`` en la carpeta del proyecto
    (la crea si no existe). Si no encuentra la estructura, usa la del script.
    """
    for folder in (SCRIPT_DIR, *SCRIPT_DIR.parents):
        docs = folder / '4. Evidencias'
        if docs.is_dir():
            out = docs / 'avance_1'
            out.mkdir(parents=True, exist_ok=True)
            return out
    return SCRIPT_DIR


OUTPUT_DIR = _find_output_dir()
LOG_FILE = OUTPUT_DIR / 'data_generation.log'
SUMMARY_FILE = OUTPUT_DIR / 'generation_summary.json'

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE, mode='w', encoding='utf-8'),
        logging.StreamHandler(),
    ],
)

# Semillas para reproducibilidad
fake = Faker('es_CO')  # Español Colombia
Faker.seed(SEED)
random.seed(SEED)
np.random.seed(SEED)


# =====================================================
# GENERADOR
# =====================================================

class DataGenerator:
    """Genera e inserta los datos sintéticos de FleetLogix tabla por tabla."""

    def __init__(self, db_config):
        self.db_config = db_config
        self.connection = None
        self.cursor = None
        self.cities = ['Bogotá', 'Medellín', 'Cali', 'Barranquilla', 'Cartagena']
        self.counters = {table: 0 for table in TARGET_COUNTS}
        self.stats = {}  # métricas extra para el resumen

    # -------------------------------------------------
    # Conexión y utilidades
    # -------------------------------------------------
    def connect(self):
        """Establecer conexión con la base de datos."""
        try:
            self.connection = psycopg2.connect(**self.db_config)
            self.cursor = self.connection.cursor()
            logging.info("Conexión exitosa a PostgreSQL")
            return True
        except Exception as e:
            logging.error(f"Error al conectar: {e}")
            return False

    def reset_tables(self):
        """Vaciar las 6 tablas y reiniciar los SERIAL para una carga limpia."""
        logging.info("Vaciando tablas (TRUNCATE ... RESTART IDENTITY)...")
        self.cursor.execute("""
            TRUNCATE maintenance, deliveries, trips, routes, drivers, vehicles
            RESTART IDENTITY CASCADE
        """)
        self.connection.commit()

    def _insert(self, query, rows, page_size=1000, commit_every=50_000, label=None):
        """
        Insertar filas con execute_values (un INSERT multi-fila por página).

        Hace commit cada ``commit_every`` filas para no mantener una
        transacción gigante abierta y reporta el progreso en el log.
        """
        for start in range(0, len(rows), commit_every):
            chunk = rows[start:start + commit_every]
            execute_values(self.cursor, query, chunk, page_size=page_size)
            self.connection.commit()
            if label and len(rows) > commit_every:
                logging.info(f"  Progreso: {start + len(chunk):,}/{len(rows):,} {label} insertados")

    # -------------------------------------------------
    # 1. Vehicles
    # -------------------------------------------------
    def generate_vehicles(self, count=200):
        """Generar vehículos con tipo, capacidad, combustible y fecha de adquisición."""
        logging.info(f"Generando {count} vehículos...")

        type_names = list(VEHICLE_TYPES)
        type_weights = [VEHICLE_TYPES[t]['prob'] for t in type_names]
        used_plates = set()
        vehicles = []

        for _ in range(count):
            v_type = random.choices(type_names, weights=type_weights)[0]
            spec = VEHICLE_TYPES[v_type]

            # Placa colombiana (ABC123) garantizando que no se repita (UNIQUE)
            while True:
                plate = (f"{fake.random_uppercase_letter()}{fake.random_uppercase_letter()}"
                         f"{fake.random_uppercase_letter()}{random.randint(100, 999)}")
                if plate not in used_plates:
                    used_plates.add(plate)
                    break

            # Adquirido en los últimos 5 años (al menos hace 1 mes)
            acquisition_date = fake.date_between(start_date='-5y', end_date='-1m')

            # 90% activos, 10% en mantenimiento
            status = random.choice(['active'] * 9 + ['maintenance'])

            vehicles.append((plate, v_type, spec['capacity'], spec['fuel'], acquisition_date, status))

        query = """
            INSERT INTO vehicles (license_plate, vehicle_type, capacity_kg,
                                  fuel_type, acquisition_date, status)
            VALUES %s
        """
        self._insert(query, vehicles)
        self.counters['vehicles'] = len(vehicles)
        logging.info(f"{len(vehicles)} vehículos insertados")

    # -------------------------------------------------
    # 2. Drivers
    # -------------------------------------------------
    def generate_drivers(self, count=400):
        """Generar conductores con licencia, teléfono y fecha de contratación."""
        logging.info(f"Generando {count} conductores...")

        used_licenses = set()
        drivers = []

        for i in range(count):
            employee_code = f"EMP{str(i + 1).zfill(4)}"
            first_name = fake.first_name()
            last_name = fake.last_name()

            # Número de licencia de 10 dígitos, único
            while True:
                license_number = str(random.randint(1_000_000_000, 9_999_999_999))
                if license_number not in used_licenses:
                    used_licenses.add(license_number)
                    break

            # Vence entre hace 1 mes y dentro de 3 años (algunas próximas a vencer).
            # Si ya venció, el conductor solo tendrá viajes anteriores al vencimiento.
            license_expiry = fake.date_between(start_date='-1m', end_date='+3y')

            phone = f"3{random.randint(100000000, 999999999)}"  # celular colombiano
            hire_date = fake.date_between(start_date='-5y', end_date='-1w')
            status = random.choice(['active'] * 19 + ['inactive'])  # 95% activos

            drivers.append((employee_code, first_name, last_name, license_number,
                            license_expiry, phone, hire_date, status))

        query = """
            INSERT INTO drivers (employee_code, first_name, last_name,
                                 license_number, license_expiry, phone,
                                 hire_date, status)
            VALUES %s
        """
        self._insert(query, drivers)
        self.counters['drivers'] = len(drivers)
        logging.info(f"{len(drivers)} conductores insertados")

    # -------------------------------------------------
    # 3. Routes
    # -------------------------------------------------
    def generate_routes(self, count=50):
        """
        Generar rutas entre las 5 ciudades.

        3 variantes por sentido si la ruta toca Bogotá y 2 en los demás casos
        (48 rutas). Las que faltan para llegar a ``count`` se agregan como
        variantes extra de los corredores más usados (Bogotá–Medellín, ...).
        """
        logging.info(f"Generando {count} rutas...")

        pairs = []
        for origin in self.cities:
            for destination in self.cities:
                if origin != destination:
                    n = 3 if 'Bogotá' in (origin, destination) else 2
                    pairs.extend([(origin, destination)] * n)

        # Completar hasta 'count' con los corredores principales
        extra = [('Bogotá', 'Medellín'), ('Medellín', 'Bogotá'),
                 ('Bogotá', 'Cali'), ('Cali', 'Bogotá')]
        i = 0
        while len(pairs) < count:
            pairs.append(extra[i % len(extra)])
            i += 1
        pairs = pairs[:count]

        routes = []
        for n, (origin, destination) in enumerate(pairs, start=1):
            distance = self._get_distance(origin, destination) + random.uniform(-50, 50)
            avg_speed = random.uniform(60, 80)              # km/h promedio
            duration = distance / avg_speed
            toll_cost = int(distance / 100) * 15000         # 15k COP por cada 100 km
            routes.append((f"R{str(n).zfill(3)}", origin, destination,
                           round(distance, 2), round(duration, 2), toll_cost))

        query = """
            INSERT INTO routes (route_code, origin_city, destination_city,
                                distance_km, estimated_duration_hours, toll_cost)
            VALUES %s
        """
        self._insert(query, routes)
        self.counters['routes'] = len(routes)
        logging.info(f"{len(routes)} rutas insertadas")

    def _get_distance(self, origin, destination):
        """Distancia aproximada por carretera entre ciudades colombianas (km)."""
        distances = {
            ('Bogotá', 'Medellín'): 440,
            ('Bogotá', 'Cali'): 460,
            ('Bogotá', 'Barranquilla'): 1000,
            ('Bogotá', 'Cartagena'): 1050,
            ('Medellín', 'Cali'): 420,
            ('Medellín', 'Barranquilla'): 640,
            ('Medellín', 'Cartagena'): 640,
            ('Cali', 'Barranquilla'): 1100,
            ('Cali', 'Cartagena'): 1100,
            ('Barranquilla', 'Cartagena'): 120,
        }
        key = tuple(sorted([origin, destination]))
        return distances.get(key, 500)

    # -------------------------------------------------
    # 4. Trips
    # -------------------------------------------------
    def generate_trips(self, count=100000):
        """
        Generar viajes durante los últimos 2 años.

        Pasos:
        1. Lee vehículos, conductores activos y rutas desde la BD.
        2. Genera ``count`` fechas de salida (menos actividad el fin de semana,
           hora según ``_get_hourly_distribution``) y las ordena.
        3. Recorre las salidas en orden cronológico y para cada una elige ruta,
           un vehículo y un conductor que estén habilitados y libres.
        4. Calcula llegada (duración estimada ±), combustible (según tipo de
           vehículo, distancia y carga), peso (40–90% de la capacidad) y estado.
        5. Marca vehículo y conductor como ocupados hasta la llegada + descanso.
        """
        logging.info(f"Generando {count:,} viajes...")

        self.cursor.execute("""
            SELECT vehicle_id, vehicle_type, capacity_kg, acquisition_date, status
            FROM vehicles
        """)
        vehicles = [(vid, vtype, float(cap), acq, st) for vid, vtype, cap, acq, st in self.cursor.fetchall()]

        self.cursor.execute("""
            SELECT driver_id, hire_date, license_expiry
            FROM drivers
            WHERE status = 'active'
        """)
        drivers = self.cursor.fetchall()

        self.cursor.execute("SELECT route_id, distance_km, estimated_duration_hours FROM routes")
        routes = [(rid, float(dist), float(dur)) for rid, dist, dur in self.cursor.fetchall()]

        out_of_service_since = NOW - timedelta(days=OUT_OF_SERVICE_DAYS)
        vehicle_free_at = {v[0]: datetime.min for v in vehicles}
        driver_free_at = {d[0]: datetime.min for d in drivers}

        def vehicle_ok(v, when, distance):
            """¿El vehículo puede hacer este viaje (sin mirar disponibilidad)?"""
            _, vtype, _, acq, status = v
            if acq > when.date():
                return False
            if status != 'active' and when > out_of_service_since:
                return False
            if vtype == 'Motocicleta' and distance > MOTO_MAX_DISTANCE_KM:
                return False
            return True

        def driver_ok(d, when):
            """¿El conductor está contratado y con licencia vigente ese día?"""
            _, hire, expiry = d
            return hire <= when.date() <= expiry

        def pick(candidates, is_ok, free_at, when, attempts=40):
            """
            Elegir al azar un recurso habilitado y libre en ``when``.
            Si no hay ninguno libre devuelve el habilitado que se libera primero.
            """
            for _ in range(attempts):
                c = random.choice(candidates)
                if is_ok(c) and free_at[c[0]] <= when:
                    return c
            pool = [c for c in candidates if is_ok(c)]
            free = [c for c in pool if free_at[c[0]] <= when]
            if free:
                return random.choice(free)
            return min(pool, key=lambda c: free_at[c[0]]) if pool else None

        departures = self._generate_departures(count)
        trips = []
        shifted = 0

        for departure in tqdm(departures, desc="Generando trips"):
            for _ in range(20):
                route_id, distance, est_duration = random.choice(routes)
                vehicle = pick(vehicles, lambda v: vehicle_ok(v, departure, distance),
                               vehicle_free_at, departure)
                driver = pick(drivers, lambda d: driver_ok(d, departure),
                              driver_free_at, departure)
                if vehicle is None or driver is None:
                    continue
                # Si alguno está ocupado, la salida se corre hasta que ambos estén libres
                start = max(departure, vehicle_free_at[vehicle[0]], driver_free_at[driver[0]])
                if (start < NOW - timedelta(hours=1)
                        and vehicle_ok(vehicle, start, distance) and driver_ok(driver, start)):
                    break
            else:
                raise RuntimeError(f"No se encontró vehículo/conductor para la salida {departure}")

            if start != departure:
                shifted += 1
            vehicle_id, vehicle_type, capacity, _, _ = vehicle
            driver_id = driver[0]

            # Duración real con variación respecto a la estimada
            actual_duration = est_duration * random.uniform(0.85, 1.3)
            arrival = start + timedelta(hours=actual_duration)

            # Peso total (40-90% de la capacidad)
            load_ratio = random.uniform(0.4, 0.9)
            total_weight = capacity * load_ratio

            # Combustible: consumo por km según tipo, +-10% según la carga
            low, high = VEHICLE_TYPES[vehicle_type]['l_per_km']
            fuel_consumed = distance * random.uniform(low, high) * (0.9 + 0.2 * load_ratio)

            # Estado: completado si ya llegó, en curso si todavía no
            if arrival <= NOW:
                status, arrival_value = 'completed', arrival
            else:
                status, arrival_value = 'in_progress', None

            trips.append((vehicle_id, driver_id, route_id, start, arrival_value,
                          round(fuel_consumed, 2), round(total_weight, 2), status))

            # Ocupar recursos hasta la llegada + descanso
            vehicle_free_at[vehicle_id] = arrival + timedelta(hours=VEHICLE_TURNAROUND_H)
            driver_free_at[driver_id] = arrival + timedelta(hours=DRIVER_REST_H)

        query = """
            INSERT INTO trips (vehicle_id, driver_id, route_id, departure_datetime,
                               arrival_datetime, fuel_consumed_liters, total_weight_kg, status)
            VALUES %s
        """
        self._insert(query, trips, commit_every=20_000, label="trips")
        self.counters['trips'] = len(trips)
        self.stats['trips_with_shifted_departure'] = shifted
        logging.info(f"{len(trips):,} viajes insertados "
                     f"({shifted:,} con salida corrida por falta de recursos libres)")

    def _generate_departures(self, count):
        """
        Generar ``count`` fechas/horas de salida ordenadas cronológicamente.

        * Día: cualquiera de los últimos ``OPERATION_DAYS`` días (hasta ayer),
          con menos peso el sábado (0.7) y el domingo (0.4).
        * Hora: según ``_get_hourly_distribution``; minuto aleatorio.
        """
        first_day = NOW.date() - timedelta(days=OPERATION_DAYS)
        day_offsets = np.arange(OPERATION_DAYS)
        weekday_weight = {5: 0.7, 6: 0.4}  # sábado, domingo
        weights = np.array([weekday_weight.get((first_day + timedelta(days=int(d))).weekday(), 1.0)
                            for d in day_offsets])
        days = np.random.choice(day_offsets, size=count, p=weights / weights.sum())
        hours = np.random.choice(24, size=count, p=self._get_hourly_distribution())
        minutes = np.random.randint(0, 60, size=count)

        base = datetime.combine(first_day, time())
        departures = [base + timedelta(days=int(d), hours=int(h), minutes=int(m))
                      for d, h, m in zip(days, hours, minutes)]
        departures.sort()
        return departures

    def _get_hourly_distribution(self):
        """
        Probabilidad de salida para cada hora del día (24 valores que suman 1).

        Pesos relativos: 0.02 de base (madrugada y noche), 0.06 entre 6am y
        8pm, 0.08 en el pico de la mañana (8am-12pm) y 0.07 en el pico de la
        tarde (2pm-6pm). Se divide por la suma porque ``np.random.choice``
        exige que las probabilidades sumen exactamente 1.
        """
        probs = np.ones(24) * 0.02   # Base 2%
        probs[6:20] = 0.06           # 6am-8pm más actividad
        probs[8:12] = 0.08           # 8am-12pm pico mañana
        probs[14:18] = 0.07          # 2pm-6pm pico tarde
        return probs / probs.sum()

    # -------------------------------------------------
    # 5. Deliveries
    # -------------------------------------------------
    def generate_deliveries(self, count=400000):
        """
        Generar entregas: entre 2 y 6 por viaje, ``count`` en total exacto.

        Las entregas se hacen en la ciudad destino de la ruta, durante el
        último tramo del viaje (último 25%, mínimo 1 hora o la mitad del
        viaje si es corto). Nunca quedan antes de la salida ni después de la
        llegada. Si el viaje sigue en curso, solo se marcan como entregadas
        las que ya ocurrieron; el resto queda 'pending'.
        """
        logging.info(f"Generando {count:,} entregas...")

        self.cursor.execute("""
            SELECT t.trip_id,
                   t.departure_datetime,
                   t.arrival_datetime,
                   t.total_weight_kg,
                   r.destination_city,
                   r.estimated_duration_hours
            FROM trips t
            JOIN routes r ON r.route_id = t.route_id
            ORDER BY t.trip_id
        """)
        trips_data = self.cursor.fetchall()

        per_trip = self._allocate_deliveries(len(trips_data), count)

        # Pools de nombres y direcciones: mucho más rápido que llamar a Faker 800k veces
        customer_pool = [fake.name() for _ in range(20_000)]
        street_pool = [fake.street_address() for _ in range(20_000)]

        deliveries = []
        counter = 0

        for (trip_id, departure, arrival, total_weight, city, est_duration), n in tqdm(
                zip(trips_data, per_trip), total=len(trips_data), desc="Generando deliveries"):
            n = int(n)
            weights = self._distribute_weight(float(total_weight), n)

            # Fin del viaje: llegada real o, si sigue en curso, la estimada
            end = arrival if arrival else departure + timedelta(hours=float(est_duration))
            duration_h = (end - departure).total_seconds() / 3600
            window_h = min(duration_h, max(0.25 * duration_h, min(1.0, 0.5 * duration_h)))
            window_start = end - timedelta(hours=window_h)
            lower = departure + timedelta(minutes=1)

            for i in range(n):
                counter += 1
                tracking_number = f"FL{NOW.year}{str(counter).zfill(8)}"
                customer_name = random.choice(customer_pool)
                delivery_address = f"{random.choice(street_pool)}, {city}"

                scheduled = window_start + timedelta(hours=window_h * (i + 0.5) / n)

                # 88% a tiempo (+-20 min), 12% con retraso (35-150 min)
                if random.random() < 0.88:
                    delta = random.randint(-20, 20)
                else:
                    delta = random.randint(35, 150)
                delivered = min(max(scheduled + timedelta(minutes=delta), lower), end)

                if arrival or delivered <= NOW:
                    status = 'delivered'
                    signature = random.random() < 0.95  # 95% con firma
                else:
                    delivered, status, signature = None, 'pending', False

                deliveries.append((trip_id, tracking_number, customer_name, delivery_address,
                                   round(float(weights[i]), 2), scheduled, delivered,
                                   status, signature))

        query = """
            INSERT INTO deliveries (trip_id, tracking_number, customer_name,
                                    delivery_address, package_weight_kg, scheduled_datetime,
                                    delivered_datetime, delivery_status, recipient_signature)
            VALUES %s
        """
        self._insert(query, deliveries, label="deliveries")
        self.counters['deliveries'] = len(deliveries)
        logging.info(f"{len(deliveries):,} entregas insertadas")

    def _allocate_deliveries(self, n_trips, total, low=2, high=6):
        """
        Número de entregas por viaje: se sortea entre 2 y 6 (promedio 4) y
        luego se ajustan viajes al azar (+1/-1, sin salir de [2, 6]) hasta
        que la suma dé exactamente ``total``.
        """
        if not (low * n_trips <= total <= high * n_trips):
            raise ValueError("No es posible repartir esa cantidad de entregas")
        alloc = np.random.choice([2, 3, 4, 5, 6], size=n_trips, p=[0.1, 0.2, 0.4, 0.2, 0.1])
        diff = total - int(alloc.sum())
        while diff != 0:
            step = 1 if diff > 0 else -1
            candidates = np.where(alloc < high)[0] if step > 0 else np.where(alloc > low)[0]
            chosen = np.random.choice(candidates, size=min(abs(diff), len(candidates)), replace=False)
            alloc[chosen] += step
            diff -= step * len(chosen)
        return alloc

    def _distribute_weight(self, total_weight, num_packages):
        """
        Repartir el peso del viaje entre los paquetes: pesos exponenciales
        normalizados al 95% del total, con mínimo 0.5 kg por paquete.
        Se vuelve a escalar si el mínimo hace que la suma pase del total.
        """
        weights = np.random.exponential(scale=1.0, size=num_packages)
        weights = weights / weights.sum() * total_weight * 0.95
        weights = np.maximum(weights, 0.5)
        if weights.sum() > total_weight:
            weights = weights / weights.sum() * total_weight * 0.95
        return np.floor(weights * 100) / 100  # truncar a 2 decimales para no pasar el total

    # -------------------------------------------------
    # 6. Maintenance
    # -------------------------------------------------
    def generate_maintenance(self, count=5000):
        """
        Generar exactamente ``count`` mantenimientos.

        Cada vehículo recibe al menos 1 y el resto se reparte en proporción a
        sus viajes (más uso = más mantenimientos). Las fechas se distribuyen
        entre su primer y su último viaje. Los vehículos con estado
        'maintenance' tienen además un mantenimiento en los últimos 15 días
        (por eso dejaron de viajar).
        """
        logging.info(f"Generando {count:,} registros de mantenimiento...")

        self.cursor.execute("""
            SELECT v.vehicle_id,
                   v.vehicle_type,
                   COUNT(t.trip_id)                         AS trip_count,
                   MIN(t.departure_datetime)                AS first_trip,
                   MAX(COALESCE(t.arrival_datetime, t.departure_datetime)) AS last_trip,
                   v.acquisition_date,
                   v.status
            FROM vehicles v
            LEFT JOIN trips t ON t.vehicle_id = v.vehicle_id
            GROUP BY v.vehicle_id, v.vehicle_type, v.acquisition_date, v.status
            ORDER BY v.vehicle_id
        """)
        vehicle_stats = pd.DataFrame(self.cursor.fetchall(), columns=[
            'vehicle_id', 'vehicle_type', 'trip_count', 'first_trip',
            'last_trip', 'acquisition_date', 'status'])

        vehicle_stats['n_maint'] = self._allocate_proportional(
            vehicle_stats['trip_count'].to_numpy(dtype=float), count)

        today = NOW.date()
        records = []

        for row in vehicle_stats.itertuples(index=False):
            n = int(row.n_maint)
            start = row.first_trip.date() if pd.notna(row.first_trip) else row.acquisition_date
            end = min(row.last_trip.date(), today) if pd.notna(row.last_trip) else today

            dates = []
            if row.status == 'maintenance':
                # Mantenimiento actual: después de su último viaje, en los últimos 15 días
                recent_start = max(end + timedelta(days=1), today - timedelta(days=OUT_OF_SERVICE_DAYS - 1))
                dates.append(recent_start + timedelta(days=random.randint(0, max(0, (today - recent_start).days))))
                n -= 1

            span = max((end - start).days, 0)
            for i in range(n):
                spacing = span / (n + 1)
                offset = spacing * (i + 1) + random.uniform(-0.3, 0.3) * spacing
                dates.append(start + timedelta(days=int(min(max(offset, 0), span))))

            factor = VEHICLE_TYPES[row.vehicle_type]['maint_factor']
            for maintenance_date in sorted(dates):
                maint_type, base_cost, days_next = random.choice(MAINTENANCE_TYPES)
                cost = base_cost * factor * random.uniform(0.8, 1.2)
                description = f"{maint_type} - {row.vehicle_type} - {maintenance_date:%Y-%m-%d}"
                next_maintenance = maintenance_date + timedelta(days=days_next)
                performed_by = f"{fake.first_name()} {fake.last_name()}"
                records.append((int(row.vehicle_id), maintenance_date, maint_type, description,
                                round(cost, 2), next_maintenance, performed_by))

        query = """
            INSERT INTO maintenance (vehicle_id, maintenance_date, maintenance_type,
                                     description, cost, next_maintenance_date, performed_by)
            VALUES %s
        """
        self._insert(query, records)
        self.counters['maintenance'] = len(records)
        logging.info(f"{len(records):,} mantenimientos insertados")

    @staticmethod
    def _allocate_proportional(weights, total):
        """
        Repartir ``total`` unidades: 1 fija por elemento y el resto en
        proporción a ``weights`` (método del mayor residuo, suma exacta).
        """
        n = len(weights)
        remaining = total - n
        if remaining < 0:
            raise ValueError("Hay más vehículos que mantenimientos a repartir")
        if weights.sum() == 0:
            weights = np.ones(n)
        raw = weights / weights.sum() * remaining
        alloc = np.floor(raw).astype(int)
        leftover = remaining - alloc.sum()
        alloc[np.argsort(-(raw - alloc))[:leftover]] += 1
        return alloc + 1

    # -------------------------------------------------
    # Validación y reporte
    # -------------------------------------------------
    def validate_data_quality(self):
        """
        Ejecutar las validaciones de integridad y reglas de negocio.

        Cada consulta devuelve la cantidad de registros que violan la regla
        (0 = OK). Retorna un diccionario {validación: violaciones}.
        """
        logging.info("VALIDANDO CALIDAD DE DATOS...")

        count_checks = {
            f"Conteo exacto - {table} = {target:,}": f"SELECT ABS(COUNT(*) - {target}) FROM {table}"
            for table, target in TARGET_COUNTS.items()
        }

        validations = {
            **count_checks,
            # --- Integridad referencial ---
            "Integridad referencial - Trips sin vehículo válido": """
                SELECT COUNT(*) FROM trips t
                LEFT JOIN vehicles v ON t.vehicle_id = v.vehicle_id
                WHERE v.vehicle_id IS NULL
            """,
            "Integridad referencial - Trips sin conductor válido": """
                SELECT COUNT(*) FROM trips t
                LEFT JOIN drivers d ON t.driver_id = d.driver_id
                WHERE d.driver_id IS NULL
            """,
            "Integridad referencial - Trips sin ruta válida": """
                SELECT COUNT(*) FROM trips t
                LEFT JOIN routes r ON t.route_id = r.route_id
                WHERE r.route_id IS NULL
            """,
            "Integridad referencial - Deliveries sin trip válido": """
                SELECT COUNT(*) FROM deliveries d
                LEFT JOIN trips t ON d.trip_id = t.trip_id
                WHERE t.trip_id IS NULL
            """,
            "Integridad referencial - Maintenance sin vehículo válido": """
                SELECT COUNT(*) FROM maintenance m
                LEFT JOIN vehicles v ON m.vehicle_id = v.vehicle_id
                WHERE v.vehicle_id IS NULL
            """,
            # --- Viajes ---
            "Consistencia temporal - Trips con arrival < departure": """
                SELECT COUNT(*) FROM trips
                WHERE arrival_datetime IS NOT NULL
                  AND arrival_datetime < departure_datetime
            """,
            "Consistencia de estado - completed sin llegada o in_progress con llegada": """
                SELECT COUNT(*) FROM trips
                WHERE (status = 'completed' AND arrival_datetime IS NULL)
                   OR (status = 'in_progress' AND arrival_datetime IS NOT NULL)
            """,
            "Viajes con salida en el futuro": """
                SELECT COUNT(*) FROM trips WHERE departure_datetime > NOW()
            """,
            "Consistencia de peso - Trips excediendo capacidad": """
                SELECT COUNT(*) FROM trips t
                JOIN vehicles v ON t.vehicle_id = v.vehicle_id
                WHERE t.total_weight_kg > v.capacity_kg
            """,
            "Conductor con viaje antes de su hire_date": """
                SELECT COUNT(*) FROM trips t
                JOIN drivers d ON t.driver_id = d.driver_id
                WHERE t.departure_datetime::date < d.hire_date
            """,
            "Conductor con licencia vencida en la fecha del viaje": """
                SELECT COUNT(*) FROM trips t
                JOIN drivers d ON t.driver_id = d.driver_id
                WHERE t.departure_datetime::date > d.license_expiry
            """,
            "Conductor inactivo con viajes": """
                SELECT COUNT(*) FROM trips t
                JOIN drivers d ON t.driver_id = d.driver_id
                WHERE d.status <> 'active'
            """,
            "Vehículo con viaje antes de su acquisition_date": """
                SELECT COUNT(*) FROM trips t
                JOIN vehicles v ON t.vehicle_id = v.vehicle_id
                WHERE t.departure_datetime::date < v.acquisition_date
            """,
            "Motocicletas en rutas de más de 200 km": f"""
                SELECT COUNT(*) FROM trips t
                JOIN vehicles v ON t.vehicle_id = v.vehicle_id
                JOIN routes r ON t.route_id = r.route_id
                WHERE v.vehicle_type = 'Motocicleta' AND r.distance_km > {MOTO_MAX_DISTANCE_KM}
            """,
            "Vehículo con viajes superpuestos": """
                SELECT COUNT(*) FROM (
                    SELECT departure_datetime,
                           LAG(COALESCE(arrival_datetime, 'infinity'::timestamp))
                               OVER (PARTITION BY vehicle_id ORDER BY departure_datetime) AS prev_arrival
                    FROM trips
                ) x
                WHERE prev_arrival > departure_datetime
            """,
            "Conductor con viajes superpuestos": """
                SELECT COUNT(*) FROM (
                    SELECT departure_datetime,
                           LAG(COALESCE(arrival_datetime, 'infinity'::timestamp))
                               OVER (PARTITION BY driver_id ORDER BY departure_datetime) AS prev_arrival
                    FROM trips
                ) x
                WHERE prev_arrival > departure_datetime
            """,
            # --- Entregas ---
            "Entregas sin tracking number": """
                SELECT COUNT(*) FROM deliveries
                WHERE tracking_number IS NULL OR tracking_number = ''
            """,
            "Viajes sin entregas": """
                SELECT COUNT(*) FROM trips t
                WHERE NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.trip_id = t.trip_id)
            """,
            "Entregas fuera del rango 2-6 por viaje": """
                SELECT COUNT(*) FROM (
                    SELECT trip_id, COUNT(*) AS n FROM deliveries GROUP BY trip_id
                ) x WHERE n NOT BETWEEN 2 AND 6
            """,
            "Entrega con delivered_datetime antes de la salida del viaje": """
                SELECT COUNT(*) FROM deliveries d
                JOIN trips t ON d.trip_id = t.trip_id
                WHERE d.delivered_datetime < t.departure_datetime
            """,
            "Entrega con delivered_datetime después de la llegada del viaje": """
                SELECT COUNT(*) FROM deliveries d
                JOIN trips t ON d.trip_id = t.trip_id
                WHERE t.arrival_datetime IS NOT NULL
                  AND d.delivered_datetime > t.arrival_datetime
            """,
            "Entrega programada antes de la salida del viaje": """
                SELECT COUNT(*) FROM deliveries d
                JOIN trips t ON d.trip_id = t.trip_id
                WHERE d.scheduled_datetime < t.departure_datetime
            """,
            "Entrega en el futuro": """
                SELECT COUNT(*) FROM deliveries WHERE delivered_datetime > NOW()
            """,
            "Estado de entrega inconsistente con delivered_datetime": """
                SELECT COUNT(*) FROM deliveries
                WHERE (delivery_status = 'delivered' AND delivered_datetime IS NULL)
                   OR (delivery_status = 'pending' AND delivered_datetime IS NOT NULL)
            """,
            "Entregas de viajes completados que siguen pending": """
                SELECT COUNT(*) FROM deliveries d
                JOIN trips t ON d.trip_id = t.trip_id
                WHERE t.status = 'completed' AND d.delivery_status <> 'delivered'
            """,
            "Suma de paquetes mayor al peso del viaje": """
                SELECT COUNT(*) FROM (
                    SELECT t.trip_id, t.total_weight_kg, SUM(d.package_weight_kg) AS w
                    FROM trips t JOIN deliveries d ON d.trip_id = t.trip_id
                    GROUP BY t.trip_id, t.total_weight_kg
                ) x WHERE w > total_weight_kg
            """,
            "Dirección de entrega distinta a la ciudad destino": """
                SELECT COUNT(*) FROM deliveries d
                JOIN trips t ON d.trip_id = t.trip_id
                JOIN routes r ON t.route_id = r.route_id
                WHERE d.delivery_address NOT LIKE '%, ' || r.destination_city
            """,
            # --- Mantenimiento ---
            "Mantenimiento antes de la adquisición del vehículo": """
                SELECT COUNT(*) FROM maintenance m
                JOIN vehicles v ON m.vehicle_id = v.vehicle_id
                WHERE m.maintenance_date < v.acquisition_date
            """,
            "Mantenimiento con fecha futura": """
                SELECT COUNT(*) FROM maintenance WHERE maintenance_date > CURRENT_DATE
            """,
            "Próximo mantenimiento no posterior al actual": """
                SELECT COUNT(*) FROM maintenance
                WHERE next_maintenance_date <= maintenance_date
            """,
            "Vehículos sin ningún mantenimiento": """
                SELECT COUNT(*) FROM vehicles v
                WHERE NOT EXISTS (SELECT 1 FROM maintenance m WHERE m.vehicle_id = v.vehicle_id)
            """,
        }

        results = {}
        for description, query in validations.items():
            self.cursor.execute(query)
            violations = int(self.cursor.fetchone()[0])
            results[description] = violations
            if violations > 0:
                logging.warning(f"  [FALLA] {description}: {violations:,} registros")
            else:
                logging.info(f"  [OK] {description}")
        return results

    def _query_df(self, sql):
        """Ejecutar una consulta y devolver el resultado como DataFrame de pandas."""
        self.cursor.execute(sql)
        columns = [c[0] for c in self.cursor.description]
        return pd.DataFrame(self.cursor.fetchall(), columns=columns)

    def generate_summary_report(self, validation_results):
        """Registrar conteos y distribuciones y guardar generation_summary.json."""
        logging.info("RESUMEN DE GENERACIÓN DE DATOS")
        logging.info("=" * 50)

        table_counts = {}
        for table in TARGET_COUNTS:
            self.cursor.execute(f"SELECT COUNT(*) FROM {table}")
            table_counts[table] = int(self.cursor.fetchone()[0])
            logging.info(f"  {table}: {table_counts[table]:,} registros")
        total_records = sum(table_counts.values())
        logging.info(f"  TOTAL: {total_records:,} registros")

        per_trip = self._query_df("""
            SELECT trip_id, COUNT(*) AS n FROM deliveries GROUP BY trip_id
        """)['n']
        logging.info(f"  Entregas por viaje: AVG={per_trip.mean():.2f}, "
                     f"MIN={per_trip.min()}, MAX={per_trip.max()}")

        by_type = self._query_df("""
            SELECT v.vehicle_type,
                   COUNT(DISTINCT v.vehicle_id) AS vehiculos,
                   COUNT(t.trip_id) AS viajes,
                   ROUND(AVG(t.fuel_consumed_liters / NULLIF(r.distance_km, 0)) * 100, 2) AS litros_100km
            FROM vehicles v
            LEFT JOIN trips t ON t.vehicle_id = v.vehicle_id
            LEFT JOIN routes r ON r.route_id = t.route_id
            GROUP BY v.vehicle_type
            ORDER BY viajes DESC
        """)
        logging.info("  Viajes por tipo de vehículo:\n" + by_type.to_string(index=False))

        status_df = self._query_df("SELECT status, COUNT(*) AS n FROM trips GROUP BY status")
        on_time = self._query_df("""
            SELECT ROUND(100.0 * AVG(CASE WHEN delivered_datetime <= scheduled_datetime
                                                + INTERVAL '30 minutes' THEN 1 ELSE 0 END), 2) AS pct
            FROM deliveries WHERE delivery_status = 'delivered'
        """)['pct'].iloc[0]
        logging.info(f"  Entregas a tiempo (<= 30 min de retraso): {on_time}%")

        validations_passed = all(v == 0 for v in validation_results.values())
        summary = {
            'generation_date': datetime.now().isoformat(),
            'reference_now': NOW.isoformat(),
            'seed': SEED,
            'total_records': total_records,
            'table_counts': table_counts,
            'target_counts': TARGET_COUNTS,
            'stats': {
                'deliveries_per_trip': {
                    'avg': round(float(per_trip.mean()), 2),
                    'min': int(per_trip.min()),
                    'max': int(per_trip.max()),
                },
                'trips_by_status': {r.status: int(r.n) for r in status_df.itertuples()},
                'trips_by_vehicle_type': {
                    r.vehicle_type: {'vehicles': int(r.vehiculos), 'trips': int(r.viajes),
                                     'liters_per_100km': float(r.litros_100km or 0)}
                    for r in by_type.itertuples()
                },
                'on_time_delivery_pct': float(on_time),
                **self.stats,
            },
            'validations': validation_results,
            'validations_passed': validations_passed,
        }

        with open(SUMMARY_FILE, 'w', encoding='utf-8') as f:
            json.dump(summary, f, indent=2, ensure_ascii=False, default=str)

        logging.info(f"Validaciones superadas: {validations_passed}")
        logging.info(f"Resumen guardado en {SUMMARY_FILE.relative_to(SCRIPT_DIR.parent) if SCRIPT_DIR.parent in SUMMARY_FILE.parents else SUMMARY_FILE}")
        return summary

    def close(self):
        """Cerrar cursor y conexión."""
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        logging.info("Conexión cerrada")


# =====================================================
# MAIN
# =====================================================

def main():
    """Generar los datos en orden de dependencias (FK), validar y reportar."""
    print("FLEETLOGIX - Generación de Datos Masivos")
    print("=" * 60)
    print(f"Objetivo: generar {sum(TARGET_COUNTS.values()):,} registros manteniendo integridad")
    print("=" * 60)

    started = datetime.now()
    generator = DataGenerator(DB_CONFIG)

    try:
        if not generator.connect():
            return

        if RESET_BEFORE_INSERT:
            generator.reset_tables()

        # Orden de carga: primero las tablas padre, luego las hijas
        generator.generate_vehicles(TARGET_COUNTS['vehicles'])
        generator.generate_drivers(TARGET_COUNTS['drivers'])
        generator.generate_routes(TARGET_COUNTS['routes'])
        generator.generate_trips(TARGET_COUNTS['trips'])
        generator.generate_deliveries(TARGET_COUNTS['deliveries'])
        generator.generate_maintenance(TARGET_COUNTS['maintenance'])

        results = generator.validate_data_quality()
        generator.generate_summary_report(results)
        logging.info(f"Tiempo total: {datetime.now() - started}")

    except Exception as e:
        logging.exception(f"Error durante la generación: {e}")
        if generator.connection:
            generator.connection.rollback()
    finally:
        generator.close()


if __name__ == "__main__":
    main()
