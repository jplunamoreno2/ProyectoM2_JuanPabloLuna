"""
FleetLogix - Avance 3: Pipeline ETL de PostgreSQL a Snowflake
=============================================================

Extrae las entregas de PostgreSQL, las transforma al modelo estrella
(``04_dimensional_model.sql``) y las carga en Snowflake.

    EXTRAER      PostgreSQL: vehículos, conductores, rutas, clientes y las
                 entregas de los viajes completados.
    TRANSFORMAR  pandas: métricas (entregas/hora, km/litro, costo, ingreso,
                 retraso), control de calidad (rechaza tiempos negativos,
                 pesos imposibles, etc.), atributos de las dimensiones y
                 calendario con festivos de Colombia.
    CARGAR       Snowflake: tablas temporales de staging (write_pandas) y
                 luego, en UNA transacción, MERGE de dimensiones (SCD tipo 1
                 y tipo 2), INSERT de hechos sin duplicados, totales diarios
                 y bitácora de la carga en JSON.

Modos de ejecución (desde la carpeta ``ProyectoM2_JuanPabloLuna``):

    python "2. Scripts/05_etl_pipeline.py" prueba
        Extrae y transforma toda la historia SIN tocar Snowflake. Sirve para
        revisar los datos antes de cargarlos.
    python "2. Scripts/05_etl_pipeline.py" completa
        Carga inicial: vacía el Data Warehouse y carga toda la historia.
    python "2. Scripts/05_etl_pipeline.py" diaria
        Carga incremental: solo los viajes completados desde la última
        carga exitosa (con 24 h de traslape; los duplicados se descartan).
    python "2. Scripts/05_etl_pipeline.py" programar
        Corre una carga diaria ahora y luego todos los días a las 02:00
        (librería ``schedule``; la terminal debe quedar abierta). Para que
        corra aunque la terminal esté cerrada, usar el Programador de tareas
        de Windows (ver el manual del Avance 3).

Configuración: el archivo ``.env`` de la raíz del proyecto (ver
``.env.example``) con los datos de PostgreSQL y de Snowflake.

Evidencias: ``4. Evidencias/avance_3/`` (log, resumen de cada
ejecución y filas rechazadas).

Cambios frente a la plantilla del curso (A3-05_etl_pipeline_estudiantes.py):

* La plantilla calculaba "tiempo de entrega" como entregada - programada y
  descartaba los negativos. En estos datos ~43% de las entregas llegan ANTES
  de la hora programada (eso es bueno), así que se perdían. Decidí medir el
  tiempo de entrega desde la salida del viaje y rechazar solo una entrega
  registrada antes de que el viaje saliera (eso sí es imposible).
* La plantilla cargaba los ID de PostgreSQL como llaves y ``customer_key = 1``
  para todos. En mi versión cada hecho busca su llave sustituta en la dimensión, y en
  las dimensiones SCD2 la versión vigente en la fecha de la entrega.
* La plantilla extraía "el día anterior" (con datos hasta nov-2026 la primera
  carga quedaba vacía) y contaba las entregas por viaje solo con lo extraído.
  Hice carga completa + incremental por marca de agua, y cuento las entregas
  por viaje en PostgreSQL sobre el viaje completo.
* La plantilla copiaba la distancia y el combustible del viaje en cada
  entrega. Los reparto entre sus entregas para que la suma de la tabla de
  hechos coincida con los viajes reales.
* El SCD2 de la plantilla consultaba una columna inexistente. En mi versión
  comparo los atributos de la versión vigente con la fuente.
* Cargo con ``write_pandas`` (archivos Parquet + COPY INTO), la carga masiva
  de Snowflake, en lugar de insertar las 400.000 filas una por una.
"""

import json
import logging
import os
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg2
import psycopg2.extensions

# snowflake-connector-python y schedule se importan solo cuando se usan,
# para que el modo 'prueba' funcione aunque todavía no estén instalados.


# =====================================================
# CONFIGURACIÓN
# =====================================================

SCRIPT_DIR = Path(__file__).resolve().parent
MODOS = ('prueba', 'completa', 'diaria', 'programar')


def _load_env_file():
    """
    Leer el archivo ``.env`` (formato CLAVE=valor) de la carpeta del script o
    de alguna carpeta superior y cargarlo como variables de entorno.
    Así las contraseñas no quedan escritas en el código.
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

POSTGRES_CONFIG = {
    'host': os.getenv('FLEETLOGIX_DB_HOST', 'localhost'),
    'database': os.getenv('FLEETLOGIX_DB_NAME', 'fleetlogix'),
    'user': os.getenv('FLEETLOGIX_DB_USER', 'postgres'),
    'password': os.getenv('FLEETLOGIX_DB_PASSWORD', 'your_password'),
    'port': int(os.getenv('FLEETLOGIX_DB_PORT', '5432')),
}

SNOWFLAKE_CONFIG = {
    'account': os.getenv('SNOWFLAKE_ACCOUNT', ''),       # ej. ABCDEFG-XY12345
    'user': os.getenv('SNOWFLAKE_USER', ''),
    'password': os.getenv('SNOWFLAKE_PASSWORD', ''),
    'role': os.getenv('SNOWFLAKE_ROLE', 'SYSADMIN'),
    'warehouse': os.getenv('SNOWFLAKE_WAREHOUSE', 'FLEETLOGIX_WH'),
    'database': os.getenv('SNOWFLAKE_DATABASE', 'FLEETLOGIX_DW'),
    'schema': os.getenv('SNOWFLAKE_SCHEMA', 'ANALYTICS'),
}

# Reglas y supuestos de negocio
ON_TIME_TOLERANCE_MIN = 30          # mismo criterio de la Query 8 del Avance 2
FUEL_PRICE_COP_PER_LITER = 5_000    # supuesto de la plantilla del curso
REVENUE_BASE_COP = 20_000           # ingreso fijo por entrega (supuesto de la plantilla)
REVENUE_PER_KG_COP = 500            # ingreso por kg (supuesto de la plantilla)
INCREMENTAL_OVERLAP_HOURS = 24      # traslape de la carga diaria
SCHEDULE_TIME = '02:00'             # hora de la carga diaria automática
SCD2_START = date(1900, 1, 1)       # inicio de la primera versión de cada fila SCD2
SCD2_END = date(9999, 12, 31)       # fin de la versión vigente


# =====================================================
# RUTAS DE SALIDA Y LOGGING
# =====================================================

def _find_output_dir():
    """Ubicar ``4. Evidencias/avance_3`` (la crea si no existe)."""
    for folder in (SCRIPT_DIR, *SCRIPT_DIR.parents):
        docs = folder / '4. Evidencias'
        if docs.is_dir():
            out = docs / 'avance_3'
            out.mkdir(parents=True, exist_ok=True)
            return out
    return SCRIPT_DIR


OUTPUT_DIR = _find_output_dir()
LOG_FILE = OUTPUT_DIR / 'etl_pipeline.log'

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE, mode='a', encoding='utf-8'),
        logging.StreamHandler(),
    ],
)
# El conector de Snowflake escribe en INFO cada llamada HTTP interna y avisa
# del proxy en cada subida de archivos. Solo se dejan sus errores.
for _ruidoso in ('snowflake', 'botocore', 'boto3', 'urllib3'):
    logging.getLogger(_ruidoso).setLevel(logging.ERROR)

# PostgreSQL devuelve NUMERIC como Decimal; se convierte a float para pandas.
_DEC2FLOAT = psycopg2.extensions.new_type(
    psycopg2.extensions.DECIMAL.values, 'DEC2FLOAT',
    lambda value, cur: float(value) if value is not None else None)
psycopg2.extensions.register_type(_DEC2FLOAT)


# =====================================================
# CONSULTAS DE EXTRACCIÓN (PostgreSQL)
# =====================================================

SQL_VEHICLES = """
    SELECT v.vehicle_id, v.license_plate, v.vehicle_type, v.capacity_kg,
           v.fuel_type, v.acquisition_date, v.status,
           MAX(m.maintenance_date) AS last_maintenance_date
    FROM vehicles v
    LEFT JOIN maintenance m
           ON m.vehicle_id = v.vehicle_id
          AND m.maintenance_date <= CURRENT_DATE
    GROUP BY v.vehicle_id
    ORDER BY v.vehicle_id
"""

# % de entregas a tiempo de cada conductor (para performance_category)
SQL_DRIVERS = """
    SELECT d.driver_id, d.employee_code, d.first_name, d.last_name,
           d.license_number, d.license_expiry, d.phone, d.hire_date, d.status,
           COUNT(del.delivery_id) AS deliveries_done,
           AVG(CASE
                   WHEN del.delivery_id IS NULL THEN NULL
                   WHEN del.delivered_datetime <= del.scheduled_datetime
                        + make_interval(mins => %(tol)s) THEN 1.0
                   ELSE 0.0
               END) AS on_time_rate
    FROM drivers d
    LEFT JOIN trips t ON t.driver_id = d.driver_id
    LEFT JOIN deliveries del
           ON del.trip_id = t.trip_id
          AND del.delivery_status = 'delivered'
    GROUP BY d.driver_id
    ORDER BY d.driver_id
"""

SQL_ROUTES = """
    SELECT route_id, route_code, origin_city, destination_city, distance_km,
           estimated_duration_hours, toll_cost
    FROM routes
    ORDER BY route_id
"""

# La fuente no tiene tabla de clientes: se arma a partir de las entregas.
SQL_CUSTOMERS = """
    SELECT d.customer_name,
           MIN(d.delivered_datetime)::date                         AS first_delivery_date,
           COUNT(*)                                                AS total_deliveries,
           MODE() WITHIN GROUP (ORDER BY r.destination_city)       AS city
    FROM deliveries d
    JOIN trips t  ON t.trip_id = d.trip_id
    JOIN routes r ON r.route_id = t.route_id
    WHERE d.delivery_status = 'delivered'
    GROUP BY d.customer_name
"""

# Entregas de viajes COMPLETADOS cuya llegada cae en la ventana (desde, hasta].
# deliveries_in_trip se cuenta sobre el viaje completo, no sobre lo extraído.
SQL_DELIVERIES = """
    WITH trip_counts AS (
        SELECT trip_id, COUNT(*) AS deliveries_in_trip
        FROM deliveries
        GROUP BY trip_id
    )
    SELECT d.delivery_id, d.trip_id, d.tracking_number, d.customer_name,
           d.package_weight_kg, d.scheduled_datetime, d.delivered_datetime,
           d.delivery_status, d.recipient_signature,
           t.vehicle_id, t.driver_id, t.route_id,
           t.departure_datetime, t.arrival_datetime, t.fuel_consumed_liters,
           v.capacity_kg,
           r.distance_km, r.toll_cost,
           tc.deliveries_in_trip
    FROM deliveries d
    JOIN trips t        ON t.trip_id = d.trip_id
    JOIN vehicles v     ON v.vehicle_id = t.vehicle_id
    JOIN routes r       ON r.route_id = t.route_id
    JOIN trip_counts tc ON tc.trip_id = d.trip_id
    WHERE t.status = 'completed'
      AND d.delivery_status = 'delivered'
      AND t.arrival_datetime >  %(desde)s
      AND t.arrival_datetime <= %(hasta)s
    ORDER BY d.delivery_id
"""

# Entregas ya hechas pero de viajes que siguen en curso: se cargan cuando el
# viaje termine (sus métricas de viaje todavía no existen).
SQL_DELIVERIES_IN_PROGRESS = """
    SELECT COUNT(*)
    FROM deliveries d
    JOIN trips t ON t.trip_id = d.trip_id
    WHERE t.status <> 'completed' AND d.delivery_status = 'delivered'
"""


# =====================================================
# CALENDARIO: FESTIVOS DE COLOMBIA
# =====================================================

DIAS = ['Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes', 'Sábado', 'Domingo']
MESES = ['Enero', 'Febrero', 'Marzo', 'Abril', 'Mayo', 'Junio', 'Julio',
         'Agosto', 'Septiembre', 'Octubre', 'Noviembre', 'Diciembre']


def _domingo_de_pascua(year):
    """Fecha del Domingo de Pascua (algoritmo de Meeus/Jones/Butcher)."""
    a = year % 19
    b, c = divmod(year, 100)
    d, e = divmod(b, 4)
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = divmod(c, 4)
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month, day = divmod(h + l - 7 * m + 114, 31)
    return date(year, month, day + 1)


def festivos_colombia(year):
    """
    Festivos de Colombia de un año: {fecha: nombre}.

    * Fijos: se celebran el día exacto.
    * Ley Emiliani (Ley 51 de 1983): se pasan al lunes siguiente.
    * Dependientes de la Pascua: Jueves y Viernes Santo; Ascensión, Corpus
      Christi y Sagrado Corazón (estos tres ya trasladados a lunes).
    """
    def lunes_siguiente(d):
        return d + timedelta(days=(7 - d.weekday()) % 7)

    fijos = {(1, 1): 'Año Nuevo', (5, 1): 'Día del Trabajo',
             (7, 20): 'Día de la Independencia', (8, 7): 'Batalla de Boyacá',
             (12, 8): 'Inmaculada Concepción', (12, 25): 'Navidad'}
    emiliani = {(1, 6): 'Reyes Magos', (3, 19): 'San José',
                (6, 29): 'San Pedro y San Pablo', (8, 15): 'Asunción de la Virgen',
                (10, 12): 'Día de la Raza', (11, 1): 'Todos los Santos',
                (11, 11): 'Independencia de Cartagena'}
    pascua = _domingo_de_pascua(year)
    moviles = [(pascua - timedelta(days=3), 'Jueves Santo'),
               (pascua - timedelta(days=2), 'Viernes Santo'),
               (pascua + timedelta(days=43), 'Ascensión del Señor'),
               (pascua + timedelta(days=64), 'Corpus Christi'),
               (pascua + timedelta(days=71), 'Sagrado Corazón')]

    lista = [(date(year, m, d), n) for (m, d), n in fijos.items()]
    lista += [(lunes_siguiente(date(year, m, d)), n) for (m, d), n in emiliani.items()]
    lista += moviles

    festivos = {}
    for dia, nombre in lista:   # si dos caen el mismo día, se unen los nombres
        festivos[dia] = f"{festivos[dia]} / {nombre}" if dia in festivos else nombre
    return festivos


# =====================================================
# UTILIDADES
# =====================================================

def months_between(start, ref):
    """Meses completos entre cada fecha de ``start`` y la fecha ``ref``."""
    s = pd.to_datetime(start)
    months = ((ref.year - s.dt.year) * 12 + (ref.month - s.dt.month)
              - (s.dt.day > ref.day).astype(int))
    return months.clip(lower=0).astype('Int64')


def to_date_objects(series):
    """Columna de fechas como objetos ``date`` (Snowflake las recibe como DATE)."""
    s = pd.to_datetime(series)
    return pd.Series([d.date() if pd.notna(d) else None for d in s],
                     index=series.index, dtype=object)


def to_jsonable(value):
    """Convertir tipos de numpy/pandas/fecha para guardarlos en JSON."""
    if isinstance(value, dict):
        return {str(k): to_jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_jsonable(v) for v in value]
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating, float)):
        return None if np.isnan(value) else round(float(value), 4)
    if isinstance(value, (datetime, date, pd.Timestamp)):
        return value.isoformat()
    return value


# =====================================================
# PIPELINE
# =====================================================

class FleetLogixETL:
    """Pipeline ETL PostgreSQL -> Snowflake de FleetLogix."""

    # Tablas del Data Warehouse que la carga completa vacía antes de cargar
    DW_TABLES = ['agg_daily_deliveries', 'fact_deliveries', 'dim_vehicle',
                 'dim_driver', 'dim_route', 'dim_customer']

    def __init__(self, mode):
        if mode not in ('prueba', 'completa', 'diaria'):
            raise ValueError(f"Modo no válido: {mode}")
        self.mode = mode
        self.pg_conn = None
        self.sf_conn = None
        self.today = date.today()
        self.started_at = datetime.now()
        self.batch_id = int(self.started_at.strftime('%Y%m%d%H%M%S'))
        self.watermark_to = None
        self.metrics = {
            'modo': mode,
            'records_extracted': 0,
            'records_transformed': 0,
            'records_rejected': 0,
            'records_loaded': 0,
            'rechazados_por_motivo': {},
            'dimensiones': {},
            'errors': 0,
        }

    # -------------------------------------------------
    # Conexiones
    # -------------------------------------------------
    def connect_postgres(self):
        self.pg_conn = psycopg2.connect(**POSTGRES_CONFIG)
        logging.info("Conectado a PostgreSQL (%s)", POSTGRES_CONFIG['database'])

    def connect_snowflake(self):
        faltan = [k for k in ('account', 'user', 'password') if not SNOWFLAKE_CONFIG[k]]
        if faltan:
            raise RuntimeError(
                "Faltan datos de Snowflake en el archivo .env: "
                + ", ".join(f"SNOWFLAKE_{k.upper()}" for k in faltan))
        import snowflake.connector
        self.sf_conn = snowflake.connector.connect(
            **SNOWFLAKE_CONFIG,
            login_timeout=60,
            session_parameters={'QUERY_TAG': f'fleetlogix_etl_{self.batch_id}'},
        )
        cur = self.sf_conn.cursor()
        cur.execute("SELECT CURRENT_ACCOUNT(), CURRENT_ROLE(), CURRENT_WAREHOUSE()")
        account, role, wh = cur.fetchone()
        logging.info("Conectado a Snowflake (cuenta %s, rol %s, warehouse %s)", account, role, wh)

    def close_connections(self):
        for conn in (self.pg_conn, self.sf_conn):
            try:
                if conn is not None:
                    conn.close()
            except Exception:
                pass
        logging.info("Conexiones cerradas")

    # -------------------------------------------------
    # EXTRAER
    # -------------------------------------------------
    def _pg_df(self, sql, params=None):
        """Ejecutar una consulta en PostgreSQL y devolver un DataFrame."""
        with self.pg_conn.cursor() as cur:
            cur.execute(sql, params)
            columns = [c.name for c in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=columns)

    def extract_dimensions(self):
        """Extraer las tablas maestras (siempre completas: son pequeñas)."""
        logging.info("Extrayendo dimensiones de PostgreSQL...")
        data = {
            'vehicles': self._pg_df(SQL_VEHICLES),
            'drivers': self._pg_df(SQL_DRIVERS, {'tol': ON_TIME_TOLERANCE_MIN}),
            'routes': self._pg_df(SQL_ROUTES),
            'customers': self._pg_df(SQL_CUSTOMERS),
        }
        for name, df in data.items():
            logging.info("  %-10s %7s filas", name, f"{len(df):,}")
        return data

    def extract_deliveries(self, desde, hasta):
        """Extraer las entregas de viajes completados con llegada en (desde, hasta]."""
        logging.info("Extrayendo entregas de viajes completados entre %s y %s...", desde, hasta)
        df = self._pg_df(SQL_DELIVERIES, {'desde': desde, 'hasta': hasta})
        self.metrics['records_extracted'] = len(df)
        with self.pg_conn.cursor() as cur:
            cur.execute(SQL_DELIVERIES_IN_PROGRESS)
            self.metrics['entregas_en_viajes_en_curso'] = cur.fetchone()[0]
        logging.info("  Extraídas %s entregas (%s más esperan a que su viaje termine)",
                     f"{len(df):,}", self.metrics['entregas_en_viajes_en_curso'])
        return df

    # -------------------------------------------------
    # TRANSFORMAR: dimensiones
    # -------------------------------------------------
    def transform_vehicles(self, df):
        out = df.copy()
        out['acquisition_date'] = to_date_objects(out['acquisition_date'])
        out['last_maintenance_date'] = to_date_objects(out['last_maintenance_date'])
        out['age_months'] = months_between(out['acquisition_date'], self.today)
        return out[['vehicle_id', 'license_plate', 'vehicle_type', 'capacity_kg', 'fuel_type',
                    'acquisition_date', 'age_months', 'status', 'last_maintenance_date']]

    def transform_drivers(self, df):
        out = df.copy()
        out['full_name'] = (out['first_name'].str.strip() + ' ' + out['last_name'].str.strip())
        out['hire_date'] = to_date_objects(out['hire_date'])
        out['license_expiry'] = to_date_objects(out['license_expiry'])
        out['experience_months'] = months_between(out['hire_date'], self.today)
        out['on_time_pct'] = (out['on_time_rate'].astype(float) * 100).round(2)

        # Desempeño por tercios del % a tiempo (solo conductores con entregas)
        out['performance_category'] = 'Sin datos'
        con_datos = out['on_time_pct'].notna()
        if con_datos.sum() >= 3:
            ranking = out.loc[con_datos, 'on_time_pct'].rank(method='first')
            out.loc[con_datos, 'performance_category'] = pd.qcut(
                ranking, 3, labels=['Bajo', 'Medio', 'Alto']).astype(str)
        return out[['driver_id', 'employee_code', 'full_name', 'license_number',
                    'license_expiry', 'phone', 'hire_date', 'experience_months', 'status',
                    'on_time_pct', 'performance_category']]

    @staticmethod
    def transform_routes(df):
        out = df.copy()
        horas = out['estimated_duration_hours'].astype(float)
        out['difficulty_level'] = np.select([horas < 4, horas <= 8], ['Fácil', 'Medio'], 'Difícil')

        caribe = {'Barranquilla', 'Cartagena'}
        origen_caribe = out['origin_city'].isin(caribe)
        destino_caribe = out['destination_city'].isin(caribe)
        out['route_type'] = np.select(
            [origen_caribe & destino_caribe, ~origen_caribe & ~destino_caribe],
            ['Regional Caribe', 'Regional Andina'], 'Nacional')
        return out[['route_id', 'route_code', 'origin_city', 'destination_city', 'distance_km',
                    'estimated_duration_hours', 'toll_cost', 'difficulty_level', 'route_type']]

    @staticmethod
    def transform_customers(df):
        out = df.copy()
        # Sufijos de empresa al final del nombre: S.A.S., S.A., Ltda., E.U., & Cía.
        empresa = r'(?:\bS\.?\s?A\.?(?:\s?S\.?)?|\bLTDA\.?|\bE\.?\s?U\.?|&\s?C[IÍ]A\.?)\s*$'
        es_empresa = out['customer_name'].astype(str).str.strip().str.contains(
            empresa, case=False, regex=True)
        out['customer_type'] = np.where(es_empresa, 'Empresa', 'Individual')

        # Categoría por número de entregas: 20% superior / 60% medio / 20% inferior
        pct = out['total_deliveries'].rank(pct=True, method='average')
        out['customer_category'] = np.select([pct > 0.8, pct <= 0.2],
                                             ['Premium', 'Ocasional'], 'Regular')
        out['first_delivery_date'] = to_date_objects(out['first_delivery_date'])
        out['total_deliveries'] = out['total_deliveries'].astype('int64')
        return out[['customer_name', 'customer_type', 'city', 'first_delivery_date',
                    'total_deliveries', 'customer_category']]

    @staticmethod
    def build_dim_date(start, end):
        """Calendario completo de ``start`` a ``end`` con festivos de Colombia."""
        dias = pd.date_range(start, end, freq='D')
        festivos = {}
        for year in range(start.year, end.year + 1):
            festivos.update(festivos_colombia(year))

        df = pd.DataFrame({'full_date': dias})
        df['date_key'] = (df['full_date'].dt.year * 10000 + df['full_date'].dt.month * 100
                          + df['full_date'].dt.day).astype('int64')
        df['day_of_week'] = df['full_date'].dt.dayofweek + 1          # 1 = lunes
        df['day_name'] = df['full_date'].dt.dayofweek.map(lambda i: DIAS[i])
        df['day_of_month'] = df['full_date'].dt.day
        df['day_of_year'] = df['full_date'].dt.dayofyear
        df['week_of_year'] = df['full_date'].dt.isocalendar().week.astype('int64')
        df['month_num'] = df['full_date'].dt.month
        df['month_name'] = df['month_num'].map(lambda m: MESES[m - 1])
        df['quarter'] = df['full_date'].dt.quarter
        df['year'] = df['full_date'].dt.year
        df['is_weekend'] = df['day_of_week'] >= 6
        nombres = df['full_date'].dt.date.map(festivos)
        df['is_holiday'] = nombres.notna()
        df['holiday_name'] = nombres.astype(object).where(nombres.notna(), None)
        df['fiscal_quarter'] = df['quarter']   # en Colombia el año fiscal = año calendario
        df['fiscal_year'] = df['year']
        df['full_date'] = to_date_objects(df['full_date'])
        cols = ['date_key', 'full_date', 'day_of_week', 'day_name', 'day_of_month',
                'day_of_year', 'week_of_year', 'month_num', 'month_name', 'quarter', 'year',
                'is_weekend', 'is_holiday', 'holiday_name', 'fiscal_quarter', 'fiscal_year']
        return df[cols]

    @staticmethod
    def build_dim_time():
        """Una fila por minuto del día (1.440 filas), time_key = HHMM."""
        rows = []
        for h in range(24):
            for m in range(60):
                if h < 6:
                    momento = 'Madrugada'
                elif h < 12:
                    momento = 'Mañana'
                elif h < 18:
                    momento = 'Tarde'
                else:
                    momento = 'Noche'
                turno = 'Turno 1' if 6 <= h < 14 else ('Turno 2' if 14 <= h < 22 else 'Turno 3')
                am_pm = 'AM' if h < 12 else 'PM'
                rows.append({
                    'time_key': h * 100 + m, 'hour': h, 'minute': m, 'second': 0,
                    'time_of_day': momento,
                    'hour_24': f"{h:02d}:{m:02d}",
                    'hour_12': f"{(h % 12) or 12:02d}:{m:02d} {am_pm}",
                    'am_pm': am_pm,
                    'is_business_hour': 8 <= h < 18,
                    'shift': turno,
                })
        return pd.DataFrame(rows)

    # -------------------------------------------------
    # TRANSFORMAR: hechos
    # -------------------------------------------------
    def transform_deliveries(self, df):
        """
        Calcular las métricas de cada entrega y aplicar el control de calidad.

        Devuelve (hechos_validos, rechazados). Cada fila rechazada lleva el
        primer motivo que incumple.
        """
        logging.info("Transformando %s entregas...", f"{len(df):,}")
        df = df.copy()
        for col in ('scheduled_datetime', 'delivered_datetime',
                    'departure_datetime', 'arrival_datetime'):
            df[col] = pd.to_datetime(df[col])
        for col in ('package_weight_kg', 'capacity_kg', 'fuel_consumed_liters',
                    'distance_km', 'toll_cost'):
            df[col] = df[col].astype(float)

        # Dato informativo: lo que la regla de la plantilla habría descartado
        self.metrics['entregas_antes_de_lo_programado'] = int(
            (df['delivered_datetime'] < df['scheduled_datetime']).sum())

        # ---- Control de calidad (en orden; se guarda el primer motivo) ----
        reglas = [
            ('Sin fecha de entrega',
             df['delivered_datetime'].isna()),
            ('Tiempo negativo: entregada antes de la salida del viaje',
             df['delivered_datetime'] < df['departure_datetime']),
            ('Entregada después de la llegada del viaje',
             df['delivered_datetime'] > df['arrival_datetime']),
            ('Viaje con duración no válida',
             df['arrival_datetime'].isna() | (df['arrival_datetime'] <= df['departure_datetime'])),
            ('Peso fuera de rango (<= 0 o mayor que la capacidad del vehículo)',
             df['package_weight_kg'].isna() | (df['package_weight_kg'] <= 0)
             | (df['package_weight_kg'] > df['capacity_kg'])),
            ('Combustible del viaje no válido',
             df['fuel_consumed_liters'].isna() | (df['fuel_consumed_liters'] <= 0)),
            ('Entrega duplicada',
             df['delivery_id'].duplicated(keep='first')),
        ]
        motivo = pd.Series(None, index=df.index, dtype=object)
        for nombre, mascara in reglas:
            mascara = mascara.fillna(False).astype(bool)
            motivo = motivo.where(motivo.notna() | ~mascara, nombre)

        rechazados = df[motivo.notna()].assign(motivo_rechazo=motivo[motivo.notna()])
        df = df[motivo.isna()].copy()
        self.metrics['records_rejected'] = len(rechazados)
        self.metrics['rechazados_por_motivo'] = rechazados['motivo_rechazo'].value_counts().to_dict()
        if len(rechazados):
            logging.warning("  %s entregas rechazadas por calidad: %s", len(rechazados),
                            self.metrics['rechazados_por_motivo'])

        # ---- Métricas ----
        n = df['deliveries_in_trip'].astype(float)
        trip_hours = (df['arrival_datetime'] - df['departure_datetime']).dt.total_seconds() / 3600
        minutos_desde_salida = (df['delivered_datetime'] - df['departure_datetime']).dt.total_seconds() / 60
        minutos_vs_programada = (df['delivered_datetime'] - df['scheduled_datetime']).dt.total_seconds() / 60

        df['delivery_time_minutes'] = minutos_desde_salida.round().astype('int64')
        df['delay_minutes'] = minutos_vs_programada.clip(lower=0).round().astype('int64')
        df['is_on_time'] = minutos_vs_programada <= ON_TIME_TOLERANCE_MIN
        df['deliveries_per_hour'] = (n / trip_hours).round(2)
        df['fuel_efficiency_km_per_liter'] = (df['distance_km'] / df['fuel_consumed_liters']).round(2)
        df['cost_per_delivery'] = ((df['fuel_consumed_liters'] * FUEL_PRICE_COP_PER_LITER
                                    + df['toll_cost']) / n).round(2)
        df['revenue_per_delivery'] = (REVENUE_BASE_COP
                                      + df['package_weight_kg'] * REVENUE_PER_KG_COP).round(2)
        # Medidas del viaje repartidas entre sus entregas (aditivas)
        df['distance_share_km'] = (df['distance_km'] / n).round(2)
        df['fuel_share_liters'] = (df['fuel_consumed_liters'] / n).round(2)

        # ---- Llaves de fecha y hora ----
        entregada = df['delivered_datetime']
        programada = df['scheduled_datetime']
        df['date_key'] = (entregada.dt.year * 10000 + entregada.dt.month * 100
                          + entregada.dt.day).astype('int64')
        df['delivery_date'] = to_date_objects(entregada)
        df['scheduled_time_key'] = (programada.dt.hour * 100 + programada.dt.minute).astype('int64')
        df['delivered_time_key'] = (entregada.dt.hour * 100 + entregada.dt.minute).astype('int64')
        df['is_damaged'] = False          # la fuente no registra daños
        df['has_signature'] = df['recipient_signature'].astype(bool)

        hechos = df[['delivery_id', 'trip_id', 'tracking_number', 'vehicle_id', 'driver_id',
                     'route_id', 'customer_name', 'delivery_date', 'date_key',
                     'scheduled_time_key', 'delivered_time_key', 'package_weight_kg',
                     'distance_share_km', 'fuel_share_liters', 'delivery_time_minutes',
                     'delay_minutes', 'deliveries_per_hour', 'fuel_efficiency_km_per_liter',
                     'cost_per_delivery', 'revenue_per_delivery', 'is_on_time', 'is_damaged',
                     'has_signature', 'delivery_status']].reset_index(drop=True)

        self.metrics['records_transformed'] = len(hechos)
        if len(hechos):
            self.watermark_to = df['arrival_datetime'].max().to_pydatetime()
        logging.info("  Transformadas %s entregas válidas", f"{len(hechos):,}")
        return hechos, rechazados

    def transform_all(self, raw_dims, raw_deliveries):
        """Aplicar todas las transformaciones."""
        dims = {
            'vehicle': self.transform_vehicles(raw_dims['vehicles']),
            'driver': self.transform_drivers(raw_dims['drivers']),
            'route': self.transform_routes(raw_dims['routes']),
            'customer': self.transform_customers(raw_dims['customers']),
        }
        primera = dims['customer']['first_delivery_date'].dropna()
        inicio = date((min(primera) if len(primera) else self.today).year, 1, 1)
        dims['date'] = self.build_dim_date(inicio, date(self.today.year + 1, 12, 31))
        dims['time'] = self.build_dim_time()
        for name, df in dims.items():
            self.metrics['dimensiones'][f'dim_{name}_fuente'] = len(df)
        hechos, rechazados = self.transform_deliveries(raw_deliveries)
        return dims, hechos, rechazados

    # -------------------------------------------------
    # CARGAR (Snowflake)
    # -------------------------------------------------
    def _stage(self, df, name):
        """
        Subir un DataFrame a una tabla TEMPORAL de Snowflake (STG_<name>).
        write_pandas lo convierte a Parquet, lo sube y hace COPY INTO.
        Las tablas temporales desaparecen solas al cerrar la sesión.
        """
        from snowflake.connector.pandas_tools import write_pandas
        table = f"STG_{name.upper()}"
        data = df.copy()
        data.columns = [c.upper() for c in data.columns]
        ok, _, nrows, _ = write_pandas(
            self.sf_conn, data, table,
            auto_create_table=True, overwrite=True, table_type='temporary',
            quote_identifiers=False, use_logical_type=True)
        if not ok or nrows != len(df):
            raise RuntimeError(f"No se pudo subir {table} ({nrows} de {len(df)} filas)")
        logging.info("  %-16s %8s filas en staging", table, f"{nrows:,}")
        return table

    def _exec(self, cur, sql, params=None, label=None):
        """Ejecutar una sentencia en Snowflake y devolver las filas afectadas."""
        cur.execute(sql, params)
        rows = cur.rowcount if cur.rowcount is not None else 0
        if label:
            logging.info("  %-45s %8s", label, f"{rows:,}")
        return rows

    def get_watermark(self):
        """Llegada de viaje más reciente cargada con éxito (para la carga diaria)."""
        cur = self.sf_conn.cursor()
        cur.execute("SELECT MAX(watermark_to) FROM etl_batch_log WHERE status = 'OK'")
        return cur.fetchone()[0]

    def _merge_insert_only(self, cur, table, stg, key, cols, label):
        """Insertar las filas nuevas (por llave) de una tabla de staging."""
        lista = ', '.join(cols)
        valores = ', '.join(f's.{c}' for c in cols)
        sql = f"""
            MERGE INTO {table} t USING {stg} s ON t.{key} = s.{key}
            WHEN NOT MATCHED THEN INSERT ({lista}) VALUES ({valores})
        """
        return self._exec(cur, sql, label=label)

    def _merge_scd1(self, cur, table, stg, key, cols, label):
        """SCD tipo 1: actualizar las filas existentes e insertar las nuevas."""
        otros = [c for c in cols if c != key]
        cambios = ' OR '.join(f't.{c} IS DISTINCT FROM s.{c}' for c in otros)
        sets = ', '.join(f'{c} = s.{c}' for c in otros)
        lista = ', '.join(cols)
        valores = ', '.join(f's.{c}' for c in cols)
        sql = f"""
            MERGE INTO {table} t USING {stg} s ON t.{key} = s.{key}
            WHEN MATCHED AND ({cambios}) THEN UPDATE SET {sets}
            WHEN NOT MATCHED THEN INSERT ({lista}) VALUES ({valores})
        """
        return self._exec(cur, sql, label=label)

    def _load_scd2(self, cur, table, stg, key, tracked, type1):
        """
        SCD tipo 2: si cambia un atributo de ``tracked`` se cierra la versión
        vigente (valid_to = ayer) y se crea una nueva desde hoy. Los
        atributos de ``type1`` solo se actualizan en la versión vigente.
        """
        cols = [key] + tracked + type1
        cambios = ' OR '.join(f'd.{c} IS DISTINCT FROM s.{c}' for c in tracked)
        stats = {}

        # a) Cambio en una versión creada HOY: se corrige en el lugar
        sets = ', '.join(f'{c} = s.{c}' for c in tracked)
        stats['corregidas_hoy'] = self._exec(cur, f"""
            UPDATE {table} d SET {sets}
            FROM {stg} s
            WHERE d.{key} = s.{key} AND d.is_current
              AND d.valid_from = CURRENT_DATE() AND ({cambios})
        """)

        # b) Cerrar las versiones vigentes que cambiaron
        stats['versiones_cerradas'] = self._exec(cur, f"""
            UPDATE {table} d
            SET valid_to = DATEADD(day, -1, CURRENT_DATE()), is_current = FALSE
            FROM {stg} s
            WHERE d.{key} = s.{key} AND d.is_current
              AND d.valid_from < CURRENT_DATE() AND ({cambios})
        """)

        # c) Insertar versión nueva para lo que no tiene versión vigente:
        #    registros nuevos (desde 1900-01-01) o recién cerrados (desde hoy)
        lista = ', '.join(cols)
        valores = ', '.join(f's.{c}' for c in cols)
        stats['versiones_nuevas'] = self._exec(cur, f"""
            INSERT INTO {table} ({lista}, valid_from, valid_to, is_current)
            SELECT {valores},
                   IFF(h.{key} IS NULL, %(inicio)s::DATE, CURRENT_DATE()),
                   %(fin)s::DATE,
                   TRUE
            FROM {stg} s
            LEFT JOIN {table} cur ON cur.{key} = s.{key} AND cur.is_current
            LEFT JOIN (SELECT DISTINCT {key} FROM {table}) h ON h.{key} = s.{key}
            WHERE cur.{key} IS NULL
        """, {'inicio': SCD2_START.isoformat(), 'fin': SCD2_END.isoformat()})

        # d) Atributos tipo 1 en la versión vigente
        sets1 = ', '.join(f'{c} = s.{c}' for c in type1)
        cambios1 = ' OR '.join(f'd.{c} IS DISTINCT FROM s.{c}' for c in type1)
        stats['actualizadas_tipo1'] = self._exec(cur, f"""
            UPDATE {table} d SET {sets1}
            FROM {stg} s
            WHERE d.{key} = s.{key} AND d.is_current AND ({cambios1})
        """)
        logging.info("  %-16s %s", table, stats)
        return stats

    def load(self, dims, hechos):
        """Subir a staging y cargar todo el modelo en una sola transacción."""
        logging.info("Subiendo datos a tablas temporales de Snowflake...")
        stg = {name: self._stage(df, name) for name, df in dims.items()}
        hay_hechos = len(hechos) > 0
        if hay_hechos:
            stg['deliveries'] = self._stage(hechos, 'deliveries')
        else:
            logging.info("  No hay entregas nuevas: solo se actualizan las dimensiones")

        cur = self.sf_conn.cursor()
        logging.info("Cargando el modelo estrella (una transacción)...")
        cur.execute("BEGIN")
        try:
            if self.mode == 'completa':
                for table in self.DW_TABLES:
                    self._exec(cur, f"DELETE FROM {table}", label=f"vaciada {table}")

            dm = self.metrics['dimensiones']
            dm['dim_date_nuevas'] = self._merge_insert_only(
                cur, 'dim_date', stg['date'], 'date_key', list(dims['date'].columns),
                'dim_date: días nuevos')
            dm['dim_time_nuevas'] = self._merge_insert_only(
                cur, 'dim_time', stg['time'], 'time_key', list(dims['time'].columns),
                'dim_time: minutos nuevos')
            dm['dim_route_cambios'] = self._merge_scd1(
                cur, 'dim_route', stg['route'], 'route_id', list(dims['route'].columns),
                'dim_route: insertadas/actualizadas')
            dm['dim_customer_cambios'] = self._merge_scd1(
                cur, 'dim_customer', stg['customer'], 'customer_name',
                list(dims['customer'].columns), 'dim_customer: insertadas/actualizadas')
            dm['dim_vehicle'] = self._load_scd2(
                cur, 'dim_vehicle', stg['vehicle'], 'vehicle_id',
                tracked=['vehicle_type', 'capacity_kg', 'fuel_type', 'status'],
                type1=['license_plate', 'acquisition_date', 'age_months', 'last_maintenance_date'])
            dm['dim_driver'] = self._load_scd2(
                cur, 'dim_driver', stg['driver'], 'driver_id',
                tracked=['status', 'license_number', 'license_expiry'],
                type1=['employee_code', 'full_name', 'phone', 'hire_date',
                       'experience_months', 'on_time_pct', 'performance_category'])

            if hay_hechos:
                self.load_facts(cur, stg['deliveries'])
                self.update_daily_totals(cur)
            cur.execute("COMMIT")
            logging.info("Transacción confirmada (COMMIT)")
        except Exception:
            cur.execute("ROLLBACK")
            logging.error("Error en la carga: se deshicieron todos los cambios (ROLLBACK)")
            raise

    def load_facts(self, cur, stg):
        """Insertar los hechos con sus llaves sustitutas, sin duplicar entregas."""
        # Diagnóstico antes de insertar
        cur.execute(f"""
            SELECT COUNT_IF(f.delivery_id IS NOT NULL)                    AS ya_cargadas,
                   COUNT_IF(f.delivery_id IS NULL AND (v.vehicle_key IS NULL
                            OR dr.driver_key IS NULL OR r.route_key IS NULL
                            OR c.customer_key IS NULL))                   AS sin_dimension
            FROM {stg} s
            LEFT JOIN fact_deliveries f ON f.delivery_id = s.delivery_id
            LEFT JOIN dim_vehicle v ON v.vehicle_id = s.vehicle_id
                 AND s.delivery_date BETWEEN v.valid_from AND v.valid_to
            LEFT JOIN dim_driver dr ON dr.driver_id = s.driver_id
                 AND s.delivery_date BETWEEN dr.valid_from AND dr.valid_to
            LEFT JOIN dim_route r    ON r.route_id = s.route_id
            LEFT JOIN dim_customer c ON c.customer_name = s.customer_name
        """)
        ya_cargadas, sin_dimension = cur.fetchone()
        self.metrics['hechos_ya_cargados_omitidos'] = ya_cargadas
        self.metrics['hechos_sin_dimension'] = sin_dimension
        if sin_dimension:
            logging.warning("  %s entregas no encontraron su dimensión y no se cargan", sin_dimension)

        inserted = self._exec(cur, f"""
            INSERT INTO fact_deliveries (
                date_key, scheduled_time_key, delivered_time_key,
                vehicle_key, driver_key, route_key, customer_key,
                delivery_id, trip_id, tracking_number,
                package_weight_kg, distance_km, fuel_consumed_liters,
                delivery_time_minutes, delay_minutes, deliveries_per_hour,
                fuel_efficiency_km_per_liter, cost_per_delivery, revenue_per_delivery,
                is_on_time, is_damaged, has_signature, delivery_status, etl_batch_id)
            SELECT s.date_key, s.scheduled_time_key, s.delivered_time_key,
                   v.vehicle_key, dr.driver_key, r.route_key, c.customer_key,
                   s.delivery_id, s.trip_id, s.tracking_number,
                   s.package_weight_kg, s.distance_share_km, s.fuel_share_liters,
                   s.delivery_time_minutes, s.delay_minutes, s.deliveries_per_hour,
                   s.fuel_efficiency_km_per_liter, s.cost_per_delivery, s.revenue_per_delivery,
                   s.is_on_time, s.is_damaged, s.has_signature, s.delivery_status,
                   %(batch)s
            FROM {stg} s
            JOIN dim_vehicle v  ON v.vehicle_id = s.vehicle_id
                 AND s.delivery_date BETWEEN v.valid_from AND v.valid_to
            JOIN dim_driver dr  ON dr.driver_id = s.driver_id
                 AND s.delivery_date BETWEEN dr.valid_from AND dr.valid_to
            JOIN dim_route r    ON r.route_id = s.route_id
            JOIN dim_customer c ON c.customer_name = s.customer_name
            WHERE NOT EXISTS (SELECT 1 FROM fact_deliveries f
                              WHERE f.delivery_id = s.delivery_id)
        """, {'batch': self.batch_id}, label='fact_deliveries: entregas insertadas')
        self.metrics['records_loaded'] = inserted

    def update_daily_totals(self, cur):
        """Recalcular los totales diarios de los días que tocó esta carga."""
        self.metrics['dias_totalizados'] = self._exec(cur, """
            MERGE INTO agg_daily_deliveries a
            USING (
                SELECT f.date_key,
                       COUNT(*)                                       AS total_deliveries,
                       COUNT_IF(f.is_on_time)                         AS on_time_deliveries,
                       ROUND(100 * COUNT_IF(f.is_on_time) / COUNT(*), 2) AS on_time_pct,
                       ROUND(AVG(f.delay_minutes), 2)                 AS avg_delay_minutes,
                       SUM(f.package_weight_kg)                       AS total_weight_kg,
                       SUM(f.distance_km)                             AS total_distance_km,
                       SUM(f.fuel_consumed_liters)                    AS total_fuel_liters,
                       SUM(f.cost_per_delivery)                       AS total_cost,
                       SUM(f.revenue_per_delivery)                    AS total_revenue,
                       COUNT(DISTINCT v.vehicle_id)                   AS active_vehicles,
                       COUNT(DISTINCT dr.driver_id)                   AS active_drivers
                FROM fact_deliveries f
                JOIN dim_vehicle v ON v.vehicle_key = f.vehicle_key
                JOIN dim_driver dr ON dr.driver_key = f.driver_key
                WHERE f.date_key IN (SELECT DISTINCT date_key FROM fact_deliveries
                                     WHERE etl_batch_id = %(batch)s)
                GROUP BY f.date_key
            ) s
            ON a.date_key = s.date_key
            WHEN MATCHED THEN UPDATE SET
                total_deliveries = s.total_deliveries, on_time_deliveries = s.on_time_deliveries,
                on_time_pct = s.on_time_pct, avg_delay_minutes = s.avg_delay_minutes,
                total_weight_kg = s.total_weight_kg, total_distance_km = s.total_distance_km,
                total_fuel_liters = s.total_fuel_liters, total_cost = s.total_cost,
                total_revenue = s.total_revenue, active_vehicles = s.active_vehicles,
                active_drivers = s.active_drivers, etl_batch_id = %(batch)s,
                updated_at = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN INSERT (
                date_key, total_deliveries, on_time_deliveries, on_time_pct, avg_delay_minutes,
                total_weight_kg, total_distance_km, total_fuel_liters, total_cost, total_revenue,
                active_vehicles, active_drivers, etl_batch_id)
            VALUES (
                s.date_key, s.total_deliveries, s.on_time_deliveries, s.on_time_pct,
                s.avg_delay_minutes, s.total_weight_kg, s.total_distance_km,
                s.total_fuel_liters, s.total_cost, s.total_revenue,
                s.active_vehicles, s.active_drivers, %(batch)s)
        """, {'batch': self.batch_id}, label='agg_daily_deliveries: días recalculados')

    def log_batch(self, status):
        """Registrar la ejecución en etl_batch_log (métricas en JSON)."""
        if self.sf_conn is None:
            return
        try:
            cur = self.sf_conn.cursor()
            cur.execute("""
                INSERT INTO etl_batch_log (batch_id, mode, status, started_at, finished_at,
                    rows_extracted, rows_rejected, rows_loaded, watermark_to, metrics)
                SELECT %(batch)s, %(mode)s, %(status)s,
                       TO_TIMESTAMP_NTZ(%(start)s), CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
                       %(ext)s, %(rej)s, %(load)s,
                       TO_TIMESTAMP_NTZ(%(wm)s), PARSE_JSON(%(metrics)s)
            """, {
                'batch': self.batch_id, 'mode': self.mode, 'status': status,
                'start': self.started_at.isoformat(sep=' '),
                'ext': self.metrics['records_extracted'],
                'rej': self.metrics['records_rejected'],
                'load': self.metrics['records_loaded'],
                'wm': self.watermark_to.isoformat(sep=' ') if self.watermark_to else None,
                'metrics': json.dumps(to_jsonable(self.metrics), ensure_ascii=False),
            })
        except Exception as e:
            logging.error("No se pudo escribir en etl_batch_log: %s", e)

    # -------------------------------------------------
    # Evidencias
    # -------------------------------------------------
    def save_evidence(self, dims=None, hechos=None, rechazados=None):
        """Guardar el resumen de la ejecución (y muestras en modo prueba)."""
        folder = OUTPUT_DIR / ('prueba' if self.mode == 'prueba' else 'cargas')
        folder.mkdir(parents=True, exist_ok=True)
        resumen = dict(self.metrics, batch_id=self.batch_id,
                       inicio=self.started_at, watermark_to=self.watermark_to)

        if hechos is not None and len(hechos):
            resumen['hechos_estadisticas'] = {
                col: hechos[col].describe().round(2).to_dict()
                for col in ('package_weight_kg', 'distance_share_km', 'fuel_share_liters',
                            'delivery_time_minutes', 'delay_minutes', 'deliveries_per_hour',
                            'fuel_efficiency_km_per_liter', 'cost_per_delivery',
                            'revenue_per_delivery')}
            resumen['hechos_pct_a_tiempo'] = round(100 * hechos['is_on_time'].mean(), 2)
            resumen['hechos_rango_fechas'] = [int(hechos['date_key'].min()),
                                             int(hechos['date_key'].max())]
            resumen['totales'] = {
                'distancia_km': round(hechos['distance_share_km'].sum(), 2),
                'combustible_litros': round(hechos['fuel_share_liters'].sum(), 2),
                'costo_cop': round(hechos['cost_per_delivery'].sum(), 2),
                'ingreso_cop': round(hechos['revenue_per_delivery'].sum(), 2),
            }
        if dims is not None:
            resumen['dimensiones_distribucion'] = {
                'vehicle_status': dims['vehicle']['status'].value_counts().to_dict(),
                'driver_performance': dims['driver']['performance_category'].value_counts().to_dict(),
                'route_type': dims['route']['route_type'].value_counts().to_dict(),
                'route_difficulty': dims['route']['difficulty_level'].value_counts().to_dict(),
                'customer_type': dims['customer']['customer_type'].value_counts().to_dict(),
                'customer_category': dims['customer']['customer_category'].value_counts().to_dict(),
                'festivos_en_calendario': int(dims['date']['is_holiday'].sum()),
            }
            if self.mode == 'prueba':
                for name, df in dims.items():
                    df.head(30).to_csv(folder / f'muestra_dim_{name}.csv', index=False,
                                       encoding='utf-8-sig')
                if hechos is not None:
                    hechos.head(200).to_csv(folder / 'muestra_fact_deliveries.csv',
                                            index=False, encoding='utf-8-sig')

        if rechazados is not None and len(rechazados):
            rechazados.to_csv(folder / f'rechazados_{self.batch_id}.csv', index=False,
                              encoding='utf-8-sig')

        nombre = 'resumen_prueba.json' if self.mode == 'prueba' else f'resumen_{self.batch_id}.json'
        (folder / nombre).write_text(
            json.dumps(to_jsonable(resumen), indent=2, ensure_ascii=False), encoding='utf-8')
        ruta = folder / nombre
        logging.info("Resumen guardado en %s", ruta.relative_to(SCRIPT_DIR.parent) if SCRIPT_DIR.parent in ruta.parents else ruta)

    # -------------------------------------------------
    # Orquestación
    # -------------------------------------------------
    def run_etl(self):
        """Ejecutar el pipeline completo. Devuelve True si terminó bien."""
        logging.info("=" * 60)
        logging.info("ETL FleetLogix - modo %s - lote %s", self.mode.upper(), self.batch_id)
        logging.info("=" * 60)
        status = 'ERROR'
        dims = hechos = rechazados = None
        try:
            self.connect_postgres()
            hasta = datetime.now()
            if self.mode == 'diaria':
                self.connect_snowflake()
                watermark = self.get_watermark()
                if watermark is None:
                    raise RuntimeError("No hay cargas previas en Snowflake: "
                                       "ejecuta primero el modo 'completa'.")
                desde = watermark - timedelta(hours=INCREMENTAL_OVERLAP_HOURS)
            else:
                desde = datetime(1900, 1, 1)

            # EXTRAER
            raw_dims = self.extract_dimensions()
            raw_deliveries = self.extract_deliveries(desde, hasta)

            # TRANSFORMAR
            dims, hechos, rechazados = self.transform_all(raw_dims, raw_deliveries)
            if self.mode == 'diaria':
                # si no llegó nada nuevo, la marca de agua se queda donde estaba
                self.watermark_to = max(filter(None, [self.watermark_to, watermark]))

            # CARGAR
            if self.mode == 'prueba':
                logging.info("Modo prueba: no se carga nada en Snowflake")
            else:
                if self.sf_conn is None:
                    self.connect_snowflake()
                self.load(dims, hechos)
            status = 'OK'
        except Exception as e:
            self.metrics['errors'] += 1
            self.metrics['error'] = str(e)
            logging.exception("Error en el ETL: %s", e)
        finally:
            self.metrics['duracion_segundos'] = round(
                (datetime.now() - self.started_at).total_seconds(), 1)
            self.log_batch(status)
            try:
                self.save_evidence(dims, hechos, rechazados)
            except Exception as e:
                logging.error("No se pudieron guardar las evidencias: %s", e)
            self.close_connections()

        logging.info("ETL %s en %.1f s | extraídas %s | rechazadas %s | cargadas %s",
                     'TERMINADO' if status == 'OK' else 'CON ERROR',
                     self.metrics['duracion_segundos'], self.metrics['records_extracted'],
                     self.metrics['records_rejected'], self.metrics['records_loaded'])
        return status == 'OK'


# =====================================================
# AUTOMATIZACIÓN
# =====================================================

def job():
    """Tarea programada: carga diaria. Un error no detiene la programación."""
    try:
        FleetLogixETL('diaria').run_etl()
    except Exception as e:
        logging.exception("La carga programada falló: %s", e)


def programar():
    """Correr la carga diaria ahora y luego todos los días a SCHEDULE_TIME."""
    import schedule
    schedule.every().day.at(SCHEDULE_TIME).do(job)
    logging.info("ETL programado todos los días a las %s. Ctrl+C para detener.", SCHEDULE_TIME)
    job()   # una ejecución inmediata para comprobar que funciona
    try:
        while True:
            schedule.run_pending()
            time.sleep(30)
    except KeyboardInterrupt:
        logging.info("Programación detenida por el usuario")


def main():
    mode = sys.argv[1].lower() if len(sys.argv) > 1 else ''
    if mode not in MODOS:
        print(__doc__)
        print(f"Indica un modo: {' | '.join(MODOS)}")
        sys.exit(1)
    if mode == 'programar':
        programar()
    else:
        ok = FleetLogixETL(mode).run_etl()
        sys.exit(0 if ok else 1)


if __name__ == '__main__':
    main()
