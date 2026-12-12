"""
FleetLogix - Avance 2: ejecución y medición de las consultas
============================================================

Lee las consultas de ``02_queries_analysis.sql`` (cada una empieza con una
marca ``-- @query N``) y, para cada una:

1. La ejecuta y guarda el resultado en un CSV.
2. Mide su tiempo con ``EXPLAIN (ANALYZE, BUFFERS)``: una ejecución de
   calentamiento y luego ``REPETICIONES`` mediciones; se reporta la mediana.
3. Guarda el plan de ejecución en texto (para leerlo) y en JSON.

Se corre dos veces:

    python "4. Evidencias/scripts_apoyo/02_queries_benchmark.py" antes
        -> línea base, sin los índices del proyecto.
    python "4. Evidencias/scripts_apoyo/02_queries_benchmark.py" despues
        -> si los índices no existen, los crea ejecutando
           03_optimization_indexes.sql; luego mide de nuevo y genera la
           comparación antes vs. después.

Todo se guarda en ``4. Evidencias/avance_2/``.

En la fase ``antes`` el script borra los índices del proyecto (los que
empiezan por ``idx_pi_``) si ya existen, para que la línea base sea limpia.
No toca ningún otro índice.

Decisión de medición: se desactiva el paralelismo de PostgreSQL en la
sesión de medición (max_parallel_workers_per_gather = 0), igual en las dos
fases. En Windows, arrancar un proceso paralelo cuesta más (~100 ms) que el
trabajo de estas consultas, y ese costo variable tapaba el efecto de los
índices (ver plan de Q4 en la primera medición). Se puede volver a activar
cambiando DESACTIVAR_PARALELISMO a False.

Segunda decisión: random_page_cost = 1.1 en la sesión, igual en las dos
fases. El valor por defecto (4) supone un disco mecánico, donde saltar a
una página cualquiera cuesta 4 veces más que leer en orden. La
documentación de PostgreSQL recomienda bajarlo (p. ej. a 1.1) con discos
SSD o cuando los datos caben en memoria; los planes muestran que aquí todo
se lee desde memoria ("shared hit"). Con el valor 4 el planificador
descartaba los índices en Q4 y Q10 aunque, cuando sí los usó, el trabajo
real fue mucho menor (ver medicion_1 y medicion_2 en las evidencias).
Para volver al valor del servidor, poner RANDOM_PAGE_COST = None.
"""

import argparse
import csv
import io
import json
import os
import re
import statistics
import sys
from datetime import datetime
from pathlib import Path

import psycopg2


# =====================================================
# CONFIGURACIÓN
# =====================================================

SCRIPT_DIR = Path(__file__).resolve().parent

def _find_project_root():
    """Carpeta del proyecto: la que contiene '2. Scripts'."""
    for folder in SCRIPT_DIR.parents:
        if (folder / '2. Scripts').is_dir():
            return folder
    return SCRIPT_DIR.parent.parent


PROJECT_ROOT = _find_project_root()
SQL_FILE = PROJECT_ROOT / '2. Scripts' / '02_queries_analysis.sql'
INDEX_FILE = PROJECT_ROOT / '2. Scripts' / '03_optimization_indexes.sql'

REPETICIONES = 5            # mediciones por consulta (después del calentamiento)
PREFIJO_INDICES = 'idx_pi_'  # prefijo de los índices creados en 03_optimization_indexes.sql
DESACTIVAR_PARALELISMO = True  # ver la explicación al inicio del archivo
RANDOM_PAGE_COST = 1.1         # None = valor del servidor (ver la explicación al inicio)
TABLAS = ['vehicles', 'drivers', 'routes', 'trips', 'deliveries', 'maintenance']


def _load_env_file():
    """Cargar el archivo .env (CLAVE=valor) más cercano como variables de entorno."""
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
    'password': os.getenv('FLEETLOGIX_DB_PASSWORD', 'your_password'),
    'port': int(os.getenv('FLEETLOGIX_DB_PORT', '5432')),
}


def _find_output_dir():
    """Ubicar (o crear) ``4. Evidencias/avance_2``."""
    for folder in (SCRIPT_DIR, *SCRIPT_DIR.parents):
        docs = folder / '4. Evidencias'
        if docs.is_dir():
            out = docs / 'avance_2'
            out.mkdir(parents=True, exist_ok=True)
            return out
    out = SCRIPT_DIR / 'evidencias_avance_2'
    out.mkdir(parents=True, exist_ok=True)
    return out


OUTPUT_DIR = _find_output_dir()


# =====================================================
# LECTURA DEL ARCHIVO SQL
# =====================================================

def leer_consultas(sql_path):
    """
    Separar el archivo en consultas usando las marcas ``-- @query <id>``.
    Devuelve una lista de diccionarios con id, título, si es solo para
    resultados y el SQL limpio (sin comentarios de línea completa ni ``;``).
    """
    consultas = []
    actual = None
    for line in sql_path.read_text(encoding='utf-8').splitlines():
        stripped = line.strip()
        marca = re.match(r'--\s*@query\s+(\S+)(.*)$', stripped)
        if marca:
            if actual:
                consultas.append(actual)
            actual = {
                'id': marca.group(1),
                'solo_resultados': 'solo_resultados' in marca.group(2),
                'titulo': None,
                'lineas': [],
            }
            continue
        if actual is None:
            continue
        if stripped.startswith('--'):
            titulo = re.match(r'--\s*(Query\s.*)$', stripped)
            if titulo and actual['titulo'] is None:
                actual['titulo'] = titulo.group(1)
            continue
        actual['lineas'].append(line)
    if actual:
        consultas.append(actual)

    for c in consultas:
        sql = '\n'.join(c.pop('lineas')).strip()
        c['sql'] = sql.rstrip(';').strip()
        if ';' in c['sql']:
            raise ValueError(f"La consulta {c['id']} tiene más de una sentencia.")
        c['titulo'] = c['titulo'] or f"Query {c['id']}"
    return consultas


def nombre_archivo(query_id):
    """'1' -> 'q01', '9_original' -> 'q09_original'."""
    m = re.match(r'(\d+)(.*)$', query_id)
    return f"q{int(m.group(1)):02d}{m.group(2)}" if m else f"q_{query_id}"


# =====================================================
# BASE DE DATOS
# =====================================================

def indices_del_proyecto(cur):
    cur.execute(
        "SELECT indexname FROM pg_indexes WHERE schemaname = 'public' AND indexname LIKE %s",
        (PREFIJO_INDICES + '%',),
    )
    return [r[0] for r in cur.fetchall()]


def crear_indices(cur):
    """Ejecutar 03_optimization_indexes.sql sentencia por sentencia."""
    texto = '\n'.join(l for l in INDEX_FILE.read_text(encoding='utf-8').splitlines()
                      if not l.strip().startswith('--'))
    for sentencia in (s.strip() for s in texto.split(';')):
        if sentencia:
            primera_linea = sentencia.splitlines()[0]
            print(f'    {primera_linea}')
            cur.execute(sentencia)


def info_entorno(cur):
    """Versión, configuración relevante, tamaño de tablas e índices existentes."""
    cur.execute('SELECT version()')
    version = cur.fetchone()[0]

    config = {}
    for setting in ('max_parallel_workers_per_gather', 'random_page_cost', 'work_mem',
                    'shared_buffers', 'effective_cache_size'):
        cur.execute(f'SHOW {setting}')
        config[setting] = cur.fetchone()[0]

    tablas = []
    for t in TABLAS:
        cur.execute(f'SELECT COUNT(*) FROM {t}')
        filas = cur.fetchone()[0]
        cur.execute('SELECT pg_size_pretty(pg_total_relation_size(%s))', (t,))
        tablas.append({'tabla': t, 'filas': filas, 'tamano_total': cur.fetchone()[0]})

    cur.execute("""
        SELECT tablename, indexname, indexdef,
               pg_size_pretty(pg_relation_size((quote_ident(schemaname) || '.' || quote_ident(indexname))::regclass))
        FROM pg_indexes
        WHERE schemaname = 'public'
        ORDER BY tablename, indexname
    """)
    indices = [{'tabla': r[0], 'indice': r[1], 'definicion': r[2], 'tamano': r[3]}
               for r in cur.fetchall()]

    return {'version': version, 'configuracion': config, 'tablas': tablas, 'indices': indices}


def a_csv(columnas, filas):
    """Convertir un resultado a texto CSV (mismo formato siempre, para poder comparar)."""
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator='\n')
    writer.writerow(columnas)
    for fila in filas:
        writer.writerow(['' if v is None else str(v) for v in fila])
    return buffer.getvalue()


def plan_json(cur, sql):
    cur.execute('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + sql)
    plan = cur.fetchone()[0]
    if isinstance(plan, str):
        plan = json.loads(plan)
    return plan


def medir(cur, sql, repeticiones):
    """Calentamiento + mediciones. Devuelve tiempos (ms), plan JSON y plan en texto."""
    plan_json(cur, sql)  # calentamiento: carga las páginas en memoria
    mediciones = []
    ultimo_plan = None
    for _ in range(repeticiones):
        ultimo_plan = plan_json(cur, sql)
        p = ultimo_plan[0]
        mediciones.append({'planificacion_ms': p['Planning Time'],
                           'ejecucion_ms': p['Execution Time']})
    cur.execute('EXPLAIN (ANALYZE, BUFFERS) ' + sql)
    plan_texto = '\n'.join(r[0] for r in cur.fetchall())
    return mediciones, ultimo_plan, plan_texto


def resumen_plan(plan):
    """Nodos del plan (tipo, tabla, índice) para ver rápido qué hizo PostgreSQL."""
    nodos = []

    def recorrer(nodo):
        partes = [nodo.get('Node Type', '')]
        if 'Relation Name' in nodo:
            partes.append(f"on {nodo['Relation Name']}")
        if 'Index Name' in nodo:
            partes.append(f"using {nodo['Index Name']}")
        nodos.append(' '.join(partes))
        for hijo in nodo.get('Plans', []):
            recorrer(hijo)

    recorrer(plan[0]['Plan'])
    return nodos


# =====================================================
# FASES
# =====================================================

def ejecutar_fase(fase):
    consultas = leer_consultas(SQL_FILE)
    carpeta_planes = OUTPUT_DIR / 'planes' / fase
    carpeta_resultados = OUTPUT_DIR / 'resultados' / fase
    carpeta_planes.mkdir(parents=True, exist_ok=True)
    carpeta_resultados.mkdir(parents=True, exist_ok=True)

    print(f'\nFase: {fase.upper()}  |  {len(consultas)} consultas leídas de {SQL_FILE.name}')
    print(f'Salida: {OUTPUT_DIR}\n')

    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("SET statement_timeout = '10min'")
    if DESACTIVAR_PARALELISMO:
        cur.execute('SET max_parallel_workers_per_gather = 0')
        print('Paralelismo desactivado en esta sesión (max_parallel_workers_per_gather = 0)')
    if RANDOM_PAGE_COST is not None:
        cur.execute(f'SET random_page_cost = {float(RANDOM_PAGE_COST)}')
        print(f'random_page_cost = {RANDOM_PAGE_COST} en esta sesión')

    existentes = indices_del_proyecto(cur)
    if fase == 'antes' and existentes:
        print(f'Borrando índices del proyecto para medir la línea base: {", ".join(existentes)}')
        for idx in existentes:
            cur.execute(f'DROP INDEX IF EXISTS {idx}')
        existentes = []
    if fase == 'despues' and not existentes:
        print(f'No hay índices idx_pi_: se crean con {INDEX_FILE.name} ...')
        crear_indices(cur)
        existentes = indices_del_proyecto(cur)
        print(f'Índices creados: {", ".join(existentes)}')

    print('Actualizando estadísticas (ANALYZE) ...')
    for t in TABLAS:
        cur.execute(f'ANALYZE {t}')

    entorno = info_entorno(cur)
    entorno['fase'] = fase
    entorno['fecha_ejecucion'] = datetime.now().isoformat(timespec='seconds')
    entorno['repeticiones'] = REPETICIONES
    entorno['indices_del_proyecto'] = existentes

    filas_tiempos = []
    for c in consultas:
        archivo = nombre_archivo(c['id'])
        print(f"- {c['titulo']}")

        cur.execute(c['sql'])
        columnas = [d[0] for d in cur.description]
        filas = cur.fetchall()
        (carpeta_resultados / f'{archivo}.csv').write_text(a_csv(columnas, filas), encoding='utf-8-sig')
        print(f'    {len(filas)} filas de resultado')

        if c['solo_resultados']:
            continue

        mediciones, plan, plan_texto = medir(cur, c['sql'], REPETICIONES)
        (carpeta_planes / f'{archivo}.txt').write_text(
            f"-- {c['titulo']}\n-- Fase: {fase}\n\n{plan_texto}\n", encoding='utf-8')
        (carpeta_planes / f'{archivo}.json').write_text(
            json.dumps(plan, indent=2, ensure_ascii=False), encoding='utf-8')

        ejecucion = [m['ejecucion_ms'] for m in mediciones]
        planificacion = [m['planificacion_ms'] for m in mediciones]
        fila = {
            'query': c['id'],
            'titulo': c['titulo'],
            'filas_resultado': len(filas),
            'ejecucion_mediana_ms': round(statistics.median(ejecucion), 3),
            'planificacion_mediana_ms': round(statistics.median(planificacion), 3),
            'total_mediana_ms': round(statistics.median(e + p for e, p in zip(ejecucion, planificacion)), 3),
            'ejecucion_min_ms': round(min(ejecucion), 3),
            'ejecucion_max_ms': round(max(ejecucion), 3),
            'mediciones_ejecucion_ms': ' / '.join(f'{x:.3f}' for x in ejecucion),
            'nodos_plan': ' > '.join(resumen_plan(plan)),
        }
        filas_tiempos.append(fila)
        print(f"    mediana {fila['total_mediana_ms']:.1f} ms "
              f"(min {fila['ejecucion_min_ms']:.1f} / max {fila['ejecucion_max_ms']:.1f})")

    conn.close()

    tiempos_file = OUTPUT_DIR / f'tiempos_{fase}.csv'
    with tiempos_file.open('w', newline='', encoding='utf-8-sig') as f:
        writer = csv.DictWriter(f, fieldnames=list(filas_tiempos[0].keys()))
        writer.writeheader()
        writer.writerows(filas_tiempos)
    (OUTPUT_DIR / f'entorno_{fase}.json').write_text(
        json.dumps(entorno, indent=2, ensure_ascii=False), encoding='utf-8')

    total = sum(f['total_mediana_ms'] for f in filas_tiempos)
    print(f'\nTiempo total (suma de medianas): {total:.1f} ms')
    print(f'Guardado: {tiempos_file.name}, entorno_{fase}.json, planes/{fase}/, resultados/{fase}/')

    if fase == 'despues':
        comparar(consultas)


def leer_tiempos(fase):
    path = OUTPUT_DIR / f'tiempos_{fase}.csv'
    with path.open(encoding='utf-8-sig') as f:
        return {r['query']: r for r in csv.DictReader(f)}


def comparar(consultas):
    """Comparar tiempos y resultados entre las fases antes y después."""
    if not (OUTPUT_DIR / 'tiempos_antes.csv').is_file():
        print('No existe tiempos_antes.csv: no se puede comparar.')
        return
    antes, despues = leer_tiempos('antes'), leer_tiempos('despues')

    filas = []
    for c in consultas:
        q = c['id']
        if c['solo_resultados'] or q not in antes or q not in despues:
            continue
        t_antes = float(antes[q]['total_mediana_ms'])
        t_despues = float(despues[q]['total_mediana_ms'])
        archivo = nombre_archivo(q) + '.csv'
        r_antes = (OUTPUT_DIR / 'resultados' / 'antes' / archivo).read_text(encoding='utf-8-sig')
        r_despues = (OUTPUT_DIR / 'resultados' / 'despues' / archivo).read_text(encoding='utf-8-sig')
        filas.append({
            'query': q,
            'titulo': c['titulo'],
            'antes_ms': round(t_antes, 3),
            'despues_ms': round(t_despues, 3),
            'mejora_pct': round(100 * (t_antes - t_despues) / t_antes, 1) if t_antes else 0.0,
            'veces_mas_rapida': round(t_antes / t_despues, 2) if t_despues else None,
            'mismo_resultado': 'si' if r_antes == r_despues else 'NO',
            'plan_antes': antes[q]['nodos_plan'],
            'plan_despues': despues[q]['nodos_plan'],
        })

    total_antes = sum(f['antes_ms'] for f in filas)
    total_despues = sum(f['despues_ms'] for f in filas)
    filas.append({
        'query': 'TOTAL',
        'titulo': 'Suma de las medianas',
        'antes_ms': round(total_antes, 3),
        'despues_ms': round(total_despues, 3),
        'mejora_pct': round(100 * (total_antes - total_despues) / total_antes, 1) if total_antes else 0.0,
        'veces_mas_rapida': round(total_antes / total_despues, 2) if total_despues else None,
        'mismo_resultado': '',
        'plan_antes': '',
        'plan_despues': '',
    })

    path = OUTPUT_DIR / 'comparacion_antes_despues.csv'
    with path.open('w', newline='', encoding='utf-8-sig') as f:
        writer = csv.DictWriter(f, fieldnames=list(filas[0].keys()))
        writer.writeheader()
        writer.writerows(filas)

    print('\nCOMPARACIÓN ANTES vs DESPUÉS')
    print(f"{'Query':<8}{'Antes ms':>12}{'Después ms':>12}{'Mejora %':>10}  Mismo resultado")
    for f in filas:
        print(f"{f['query']:<8}{f['antes_ms']:>12.1f}{f['despues_ms']:>12.1f}{f['mejora_pct']:>10.1f}  {f['mismo_resultado']}")
    print(f'\nGuardado: {path.name}')
    print('Si algún resultado sale distinto, revisa si corriste las dos fases en días '
          'diferentes (las consultas usan CURRENT_DATE).')


def main():
    parser = argparse.ArgumentParser(description='Ejecuta y mide las consultas del Avance 2.')
    parser.add_argument('fase', choices=['antes', 'despues'],
                        help="'antes' = línea base sin índices del proyecto; 'despues' = con índices")
    args = parser.parse_args()
    try:
        ejecutar_fase(args.fase)
    except psycopg2.OperationalError as e:
        print(f'\nNo se pudo conectar a PostgreSQL: {e}')
        print('Revisa que el servicio esté corriendo y la contraseña en el archivo .env.')
        sys.exit(1)


if __name__ == '__main__':
    main()
