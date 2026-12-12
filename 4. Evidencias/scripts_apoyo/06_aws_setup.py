"""
FleetLogix - Avance 4: infraestructura en AWS
=============================================

Mi versión de la plantilla del curso (A4-06_aws_setup.py), completada y con los
cambios que explico más abajo.
Crea con Python y boto3 (el SDK de AWS) la arquitectura del Avance 4:

    API Gateway (HTTP API)  puerta de entrada de la app de los conductores
    4 funciones Lambda      verificar entrega, calcular ETA, alerta de desvío,
                            archivar el histórico del día en S3
    EventBridge             dispara el archivo diario (01:00 de Colombia)
    DynamoDB (4 tablas)     estado actual: entregas, posiciones, rutas, alertas
    S3                      histórico organizado por fecha (year=/month=/day=)
    RDS PostgreSQL 18       la base transaccional, migrada desde el PC local
    SNS                     alertas por correo al equipo de operaciones
    CloudWatch              logs con retención de 14 días y 9 alarmas
    IAM                     un rol por Lambda con permisos mínimos

Modos de ejecución (desde la carpeta ``ProyectoM2_JuanPabloLuna``):

    python "4. Evidencias/scripts_apoyo/06_aws_setup.py" plan
        (Modo por defecto.) Muestra todo lo que se crearía, con su
        configuración, SIN conectarse a AWS y sin necesitar boto3. Guarda el
        plan en ``4. Evidencias/avance_4/aws_plan.json``.
    python "4. Evidencias/scripts_apoyo/06_aws_setup.py" crear
        Crea la infraestructura. Requiere una cuenta de AWS, ``aws configure``
        con un usuario IAM (no la cuenta root), ``pip install boto3`` y en el
        ``.env`` la contraseña de RDS (FLEETLOGIX_RDS_PASSWORD).
    python "4. Evidencias/scripts_apoyo/06_aws_setup.py" migrar
        Copia la base PostgreSQL local a RDS (pg_dump + pg_restore), valida
        que los conteos de las 6 tablas coincidan y toma un snapshot.
    python "4. Evidencias/scripts_apoyo/06_aws_setup.py" sincronizar
        Carga en DynamoDB, desde RDS, los puntos de las 50 rutas y el estado de
        las entregas recientes y pendientes.
    python "4. Evidencias/scripts_apoyo/06_aws_setup.py" eliminar
        Borra todo lo creado (pide confirmación). RDS es lo único que cobra
        aunque no se use: eliminarlo al terminar las pruebas.

IMPORTANTE: este script se escribió y revisó, pero NO se ejecutó contra AWS
(el Avance 4 se entrega documentado, sin crear la cuenta). El modo ``plan`` sí
se ejecutó. Las Lambdas se probaron en el notebook del Avance 4 con un
simulador local de DynamoDB, S3 y SNS.

Cambios frente a la plantilla del curso:

* RDS: la contraseña estaba escrita en el código ('FleetLogix2024!'); ahora
  viene del ``.env``. La base no estaba encriptada (la presentación lo pide):
  ahora ``StorageEncrypted=True``. Estaba abierta a internet
  (``PubliclyAccessible=True``); ahora es privada y solo se abre de forma
  temporal, a una IP, para migrar. PostgreSQL 15.4 (de 2023) pasa a 18, la
  misma versión mayor del PostgreSQL local (18.6): un dump de una versión más
  nueva no siempre se puede restaurar en una más vieja. Clase db.t4g.micro
  (Graviton, más barata que db.t3.micro) y disco gp3.
* Las ventanas de backup y mantenimiento de RDS están en hora UTC. La plantilla
  ponía el backup a las 03:00 UTC = 22:00 de Colombia, en pleno turno 3. Ahora
  es 03:00-04:00 de Colombia y el mantenimiento el domingo de madrugada.
* El snapshot "inicial" se pedía segundos después de crear RDS, cuando la
  instancia aún está en estado 'creating': fallaba siempre. Además habría sido
  el snapshot de una base vacía. Decidí tomar el snapshot después de migrar y
  validar los datos.
* ``migrar_datos_postgresql()`` no migraba: escribía un script de bash (que no
  corre directamente en Windows) con estos problemas: el ``CREATE DATABASE``
  se conectaba a una base inexistente (``fleetlogix_admin``), el dump llevaba
  los dueños y permisos del usuario local ``postgres`` (no existe en RDS) y no
  usaba SSL (RDS con PostgreSQL 15 o superior lo exige por defecto). Ahora lo
  hace Python, sin bash, y al final compara los conteos de las 6 tablas.
* S3: el nombre 'fleetlogix-data' casi seguro ya existe (los nombres de bucket
  son únicos en TODO AWS); ahora lleva el número de cuenta. Se bloquea el
  acceso público. "Organizar por fecha" no lo hacía la regla de ciclo de vida
  (solo pasaba archivos a Glacier): ahora lo hace la Lambda 4 con carpetas
  year=/month=/day=.
* DynamoDB: TTL en ``vehicle_tracking`` (7 días) y ``alerts_history`` (90 días)
  para que no crezcan sin límite, y recuperación a un punto en el tiempo (PITR)
  en ``deliveries_status`` y ``routes_waypoints``.
* IAM: la plantilla daba acceso TOTAL a DynamoDB, S3 y SNS (``*FullAccess``) a
  un solo rol. Ahora cada Lambda tiene su rol con solo las acciones y tablas
  que usa.
* Creo las piezas que la plantilla dejaba como "próximos pasos": tema SNS,
  Lambdas, API Gateway, regla de EventBridge y alarmas de CloudWatch.
"""

import json
import os
import shutil
import subprocess
import sys
import time
import zipfile
from datetime import datetime, timedelta
from io import BytesIO
from pathlib import Path

# boto3 y psycopg2 se importan solo cuando se usan, para que el modo 'plan'
# funcione en cualquier PC.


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
LAMBDA_DIR = PROJECT_ROOT / '2. Scripts' / 'lambda_functions'
MODOS = ('plan', 'crear', 'migrar', 'sincronizar', 'eliminar')


def _load_env_file():
    """Leer el ``.env`` (CLAVE=valor) de esta carpeta o de una superior."""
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

EVID_DIR = PROJECT_ROOT / '4. Evidencias' / 'avance_4'

AWS_REGION = os.getenv('AWS_REGION', 'us-east-1')
TAGS = {'Project': 'FleetLogix', 'Environment': 'Development'}

LOCAL_PG = {
    'host': os.getenv('FLEETLOGIX_DB_HOST', 'localhost'),
    'port': int(os.getenv('FLEETLOGIX_DB_PORT', '5432')),
    'database': os.getenv('FLEETLOGIX_DB_NAME', 'fleetlogix'),
    'user': os.getenv('FLEETLOGIX_DB_USER', 'postgres'),
    'password': os.getenv('FLEETLOGIX_DB_PASSWORD', ''),
}

RDS_CONFIG = {
    'DBInstanceIdentifier': 'fleetlogix-db',
    'DBInstanceClass': 'db.t4g.micro',         # 2 vCPU, 1 GB; ~USD 12 al mes
    'Engine': 'postgres',
    'EngineVersion': '18',                      # versión mayor; RDS elige la menor vigente
                                                # (la base 'fleetlogix' la crea la migración)
    'MasterUsername': os.getenv('FLEETLOGIX_RDS_USER', 'fleetlogix_admin'),
    'AllocatedStorage': 20,                     # GB; la base local ocupa mucho menos
    'MaxAllocatedStorage': 50,                  # crece sola si se llena (hasta 50 GB)
    'StorageType': 'gp3',
    'StorageEncrypted': True,                   # encriptación en reposo (llave de AWS KMS)
    'PubliclyAccessible': False,                # privada; se abre temporalmente para migrar
    'MultiAZ': False,                           # una zona: suficiente para desarrollo
    'BackupRetentionPeriod': 7,                 # backups automáticos diarios, 7 días
    'PreferredBackupWindow': '08:00-09:00',     # UTC = 03:00-04:00 Colombia
    'PreferredMaintenanceWindow': 'sun:09:30-sun:10:30',   # UTC = domingo 04:30-05:30 Colombia
    'AutoMinorVersionUpgrade': True,
    'CopyTagsToSnapshot': True,
    'DeletionProtection': False,                # True en producción
}
RDS_DATABASE = 'fleetlogix'

S3_BUCKET_PREFIX = 'fleetlogix-data'            # + número de cuenta
S3_LIFECYCLE = [
    # El histórico crudo pasa a Glacier Flexible Retrieval a los 90 días
    {'ID': 'raw-data-a-glacier', 'Filter': {'Prefix': 'raw-data/'}, 'Status': 'Enabled',
     'Transitions': [{'Days': 90, 'StorageClass': 'GLACIER'}]},
    # Los logs exportados se borran al año
    {'ID': 'logs-expiran', 'Filter': {'Prefix': 'logs/'}, 'Status': 'Enabled',
     'Expiration': {'Days': 365}},
]

DYNAMO_TABLES = [
    {'TableName': 'deliveries_status', 'pk': 'delivery_id', 'sk': None, 'ttl': None, 'pitr': True,
     'uso': 'Estado actual de cada entrega (pending / delivered). Lo lee la Lambda 1.'},
    {'TableName': 'vehicle_tracking', 'pk': 'vehicle_id', 'sk': 'timestamp', 'ttl': 'expires_at', 'pitr': False,
     'uso': 'Cada cálculo de ETA con la posición del vehículo. Lo escribe la Lambda 2; TTL 7 días.'},
    {'TableName': 'routes_waypoints', 'pk': 'route_id', 'sk': None, 'ttl': None, 'pitr': True,
     'uso': 'Puntos (lat, lon) de cada una de las 50 rutas. Lo lee la Lambda 3.'},
    {'TableName': 'alerts_history', 'pk': 'vehicle_id', 'sk': 'timestamp', 'ttl': 'expires_at', 'pitr': False,
     'uso': 'Alertas de desvío. Lo escribe la Lambda 3; TTL 90 días.'},
]

SNS_TOPIC = 'fleetlogix-alerts'
ALERT_EMAIL = os.getenv('FLEETLOGIX_ALERT_EMAIL', '')

LAMBDA_RUNTIME = 'python3.13'
LAMBDA_ARCH = 'arm64'                           # Graviton: ~20% más barato por GB-segundo
LOG_RETENTION_DAYS = 14

# Permisos de cada Lambda: (acciones, recursos). {acct}, {bucket} y {topic}
# se reemplazan al crear los roles.
LAMBDAS = {
    'fleetlogix-verificar-entrega': {
        'archivo': 'verificar_entrega.py', 'memoria': 128, 'timeout': 10,
        'env': {'DELIVERIES_TABLE': 'deliveries_status'},
        'disparador': 'POST /deliveries/verify',
        'permisos': [(['dynamodb:GetItem'], ['table/deliveries_status'])],
    },
    'fleetlogix-calcular-eta': {
        'archivo': 'calcular_eta.py', 'memoria': 128, 'timeout': 10,
        'env': {'TRACKING_TABLE': 'vehicle_tracking', 'ROAD_FACTOR': '1.0', 'TRACKING_TTL_DAYS': '7'},
        'disparador': 'POST /vehicles/eta',
        'permisos': [(['dynamodb:PutItem'], ['table/vehicle_tracking'])],
    },
    'fleetlogix-alerta-desvio': {
        'archivo': 'alerta_desvio.py', 'memoria': 128, 'timeout': 10,
        'env': {'ROUTES_TABLE': 'routes_waypoints', 'ALERTS_TABLE': 'alerts_history',
                'SNS_TOPIC_ARN': '{topic}', 'DEVIATION_THRESHOLD_KM': '5', 'ALERT_COOLDOWN_MIN': '15'},
        'disparador': 'POST /tracking/location',
        'permisos': [(['dynamodb:GetItem'], ['table/routes_waypoints']),
                     (['dynamodb:PutItem', 'dynamodb:Query'], ['table/alerts_history']),
                     (['sns:Publish'], ['{topic}'])],
    },
    'fleetlogix-archivar-historico': {
        'archivo': 'archivar_historico.py', 'memoria': 256, 'timeout': 120,
        'env': {'HISTORICOS_BUCKET': '{bucket}', 'ARCHIVE_TABLES': 'vehicle_tracking,alerts_history'},
        'disparador': 'EventBridge cron(0 6 * * ? *)  (01:00 Colombia)',
        'permisos': [(['dynamodb:Scan'], ['table/vehicle_tracking', 'table/alerts_history']),
                     (['s3:PutObject'], ['arn:aws:s3:::{bucket}/raw-data/*'])],
    },
}

API_NAME = 'fleetlogix-api'
API_THROTTLING = {'ThrottlingBurstLimit': 100, 'ThrottlingRateLimit': 50}   # peticiones/s
ARCHIVE_RULE = 'fleetlogix-archivar-diario'
ARCHIVE_SCHEDULE = 'cron(0 6 * * ? *)'

# 9 alarmas: dentro de las 10 gratuitas de CloudWatch. Todas avisan por SNS.
ALARMAS = [
    *[{'nombre': f'{fn}-errores', 'namespace': 'AWS/Lambda', 'metrica': 'Errors',
       'dims': {'FunctionName': fn}, 'estadistica': 'Sum', 'periodo': 300, 'evaluaciones': 1,
       'umbral': 1, 'comparacion': 'GreaterThanOrEqualToThreshold',
       'por_que': 'La función falló al menos una vez en 5 minutos'} for fn in LAMBDAS],
    {'nombre': 'fleetlogix-lambda-throttles', 'namespace': 'AWS/Lambda', 'metrica': 'Throttles',
     'dims': {}, 'estadistica': 'Sum', 'periodo': 300, 'evaluaciones': 1, 'umbral': 1,
     'comparacion': 'GreaterThanOrEqualToThreshold',
     'por_que': 'AWS rechazó invocaciones por exceso de concurrencia: se pierden eventos de la app'},
    {'nombre': 'fleetlogix-api-5xx', 'namespace': 'AWS/ApiGateway', 'metrica': '5xx',
     'dims': {'ApiId': '{api_id}'}, 'estadistica': 'Sum', 'periodo': 300, 'evaluaciones': 1,
     'umbral': 5, 'comparacion': 'GreaterThanOrEqualToThreshold',
     'por_que': 'La API devolvió 5 o más errores de servidor en 5 minutos: la app no puede reportar'},
    {'nombre': 'fleetlogix-alerta-desvio-duracion', 'namespace': 'AWS/Lambda', 'metrica': 'Duration',
     'dims': {'FunctionName': 'fleetlogix-alerta-desvio'}, 'estadistica': 'Average', 'periodo': 300,
     'evaluaciones': 3, 'umbral': 2000, 'comparacion': 'GreaterThanThreshold',
     'por_que': 'La función de tiempo real tarda más de 2 s en promedio durante 15 minutos'},
    {'nombre': 'fleetlogix-rds-cpu', 'namespace': 'AWS/RDS', 'metrica': 'CPUUtilization',
     'dims': {'DBInstanceIdentifier': RDS_CONFIG['DBInstanceIdentifier']}, 'estadistica': 'Average',
     'periodo': 300, 'evaluaciones': 3, 'umbral': 80, 'comparacion': 'GreaterThanThreshold',
     'por_que': 'RDS al 80% de CPU por 15 minutos; en una t4g también gasta créditos de CPU'},
    {'nombre': 'fleetlogix-rds-disco', 'namespace': 'AWS/RDS', 'metrica': 'FreeStorageSpace',
     'dims': {'DBInstanceIdentifier': RDS_CONFIG['DBInstanceIdentifier']}, 'estadistica': 'Minimum',
     'periodo': 300, 'evaluaciones': 1, 'umbral': 2 * 1024 ** 3, 'comparacion': 'LessThanThreshold',
     'por_que': 'Quedan menos de 2 GB libres en la base'},
]

# Coordenadas aproximadas del centro de las 5 ciudades de FleetLogix.
# PostgreSQL no guarda coordenadas: se usan para los puntos de las rutas.
CIUDADES = {
    'Bogotá': (4.7110, -74.0721),
    'Medellín': (6.2442, -75.5812),
    'Cali': (3.4516, -76.5320),
    'Barranquilla': (10.9685, -74.7813),
    'Cartagena': (10.3910, -75.4794),
}


def construir_waypoints(origen, destino, n_puntos=21):
    """
    Puntos (lat, lon) de una ruta: n_puntos en línea recta entre las dos
    ciudades. Es un sustituto: en producción los puntos saldrían del trazado
    real de la carretera (por ejemplo, de los GPS de viajes anteriores).
    """
    (lat1, lon1), (lat2, lon2) = CIUDADES[origen], CIUDADES[destino]
    return [{'lat': round(lat1 + (lat2 - lat1) * i / (n_puntos - 1), 5),
             'lon': round(lon1 + (lon2 - lon1) * i / (n_puntos - 1), 5)}
            for i in range(n_puntos)]


# =====================================================
# UTILIDADES
# =====================================================

def titulo(texto):
    print(f'\n{texto}\n' + '-' * len(texto))


def clientes():
    """Clientes de boto3 (se importa aquí para que 'plan' no lo necesite)."""
    try:
        import boto3
    except ImportError:
        sys.exit('Falta boto3. Instálelo con:  pip install boto3')
    nombres = ['sts', 'rds', 's3', 'dynamodb', 'sns', 'iam', 'lambda', 'apigatewayv2',
               'events', 'cloudwatch', 'logs']
    return {n: boto3.client(n, region_name=AWS_REGION) for n in nombres}


def codigo_error(e):
    """Código de un error de AWS (botocore ClientError), o '' si no es de AWS."""
    return getattr(e, 'response', {}).get('Error', {}).get('Code', '')


def tags_lista(extra=None):
    return [{'Key': k, 'Value': v} for k, v in {**TAGS, **(extra or {})}.items()]


def reemplazar(texto, valores):
    for k, v in valores.items():
        texto = texto.replace('{' + k + '}', str(v))
    return texto


def guardar_json(nombre, datos):
    EVID_DIR.mkdir(parents=True, exist_ok=True)
    ruta = EVID_DIR / nombre
    ruta.write_text(json.dumps(datos, indent=2, ensure_ascii=False, default=str), encoding='utf-8')
    return ruta


# =====================================================
# MODO PLAN (sin AWS)
# =====================================================

def politica_lambda(fn, acct, bucket, topic):
    """Documento de la política IAM (permisos mínimos) de una Lambda."""
    valores = {'acct': acct, 'bucket': bucket, 'topic': topic}
    statements = []
    for acciones, recursos in LAMBDAS[fn]['permisos']:
        arns = []
        for r in recursos:
            r = reemplazar(r, valores)
            arns.append(f'arn:aws:dynamodb:{AWS_REGION}:{acct}:{r}' if r.startswith('table/') else r)
        statements.append({'Effect': 'Allow', 'Action': acciones, 'Resource': arns})
    return {'Version': '2012-10-17', 'Statement': statements}


def plan():
    acct, bucket = '<ACCOUNT_ID>', f'{S3_BUCKET_PREFIX}-<ACCOUNT_ID>'
    topic = f'arn:aws:sns:{AWS_REGION}:{acct}:{SNS_TOPIC}'
    recursos = {
        'region': AWS_REGION,
        'generado': datetime.now().isoformat(timespec='seconds'),
        'rds': {k: v for k, v in RDS_CONFIG.items()} | {'base_migrada': RDS_DATABASE},
        's3': {'bucket': bucket, 'acceso_publico': 'bloqueado', 'encriptacion': 'SSE-S3 (AES-256)',
               'organizacion': 'raw-data/<tabla>/year=AAAA/month=MM/day=DD/', 'ciclo_de_vida': S3_LIFECYCLE},
        'dynamodb': [{'tabla': t['TableName'], 'llave_particion': t['pk'], 'llave_orden': t['sk'],
                      'modo': 'PAY_PER_REQUEST (on-demand)', 'ttl': t['ttl'], 'pitr': t['pitr'],
                      'encriptacion': 'por defecto (llave de AWS)', 'uso': t['uso']} for t in DYNAMO_TABLES],
        'sns': {'tema': SNS_TOPIC, 'suscripcion_correo': ALERT_EMAIL or '(definir FLEETLOGIX_ALERT_EMAIL)'},
        'lambdas': [{'nombre': fn, 'archivo': f'lambda_functions/{c["archivo"]}',
                     'handler': c['archivo'].replace('.py', '.lambda_handler'), 'runtime': LAMBDA_RUNTIME,
                     'arquitectura': LAMBDA_ARCH, 'memoria_mb': c['memoria'], 'timeout_s': c['timeout'],
                     'disparador': c['disparador'],
                     'variables': {k: reemplazar(v, {'bucket': bucket, 'topic': topic}) for k, v in c['env'].items()},
                     'rol': f'{fn}-role', 'politica': politica_lambda(fn, acct, bucket, topic)}
                    for fn, c in LAMBDAS.items()],
        'api_gateway': {'nombre': API_NAME, 'tipo': 'HTTP API', 'etapa': '$default (auto-deploy)',
                        'rutas': [c['disparador'] for c in LAMBDAS.values() if c['disparador'].startswith('POST')],
                        'limites': API_THROTTLING},
        'eventbridge': {'regla': ARCHIVE_RULE, 'horario': ARCHIVE_SCHEDULE,
                        'destino': 'fleetlogix-archivar-historico'},
        'cloudwatch': {'retencion_logs_dias': LOG_RETENTION_DAYS,
                       'alarmas': [{'nombre': a['nombre'], 'metrica': f'{a["namespace"]} {a["metrica"]}',
                                    'condicion': f'{a["estadistica"]} {a["comparacion"]} {a["umbral"]} '
                                                 f'({a["evaluaciones"]} x {a["periodo"]} s)',
                                    'por_que': a['por_que']} for a in ALARMAS]},
    }

    titulo(f'PLAN DE INFRAESTRUCTURA FLEETLOGIX ({AWS_REGION}) - no se conecta a AWS')
    print(f"RDS        {RDS_CONFIG['DBInstanceIdentifier']}: PostgreSQL {RDS_CONFIG['EngineVersion']}, "
          f"{RDS_CONFIG['DBInstanceClass']}, {RDS_CONFIG['AllocatedStorage']} GB {RDS_CONFIG['StorageType']}, "
          f"encriptada, privada, backups {RDS_CONFIG['BackupRetentionPeriod']} días")
    print(f'S3         {bucket}: acceso público bloqueado, histórico por fecha, Glacier a los 90 días')
    for t in DYNAMO_TABLES:
        llave = t['pk'] + (f" + {t['sk']}" if t['sk'] else '')
        extras = ', '.join(x for x in [f"TTL {t['ttl']}" if t['ttl'] else '', 'PITR' if t['pitr'] else ''] if x)
        print(f"DynamoDB   {t['TableName']:<18} llave {llave:<24} {extras}")
    print(f'SNS        {SNS_TOPIC}')
    for fn, c in LAMBDAS.items():
        print(f"Lambda     {fn:<30} {c['disparador']}")
    print(f'API        {API_NAME} (HTTP API) con {len(recursos["api_gateway"]["rutas"])} rutas')
    print(f'EventBridge {ARCHIVE_RULE}: {ARCHIVE_SCHEDULE}')
    print(f'CloudWatch {len(ALARMAS)} alarmas, logs {LOG_RETENTION_DAYS} días')
    print(f'IAM        {len(LAMBDAS)} roles (uno por Lambda) con permisos mínimos')

    ruta = guardar_json('aws_plan.json', recursos)
    print(f'\nPlan completo guardado en: {ruta.relative_to(PROJECT_ROOT)}')
    return recursos


# =====================================================
# MODO CREAR
# =====================================================

def crear_tema_sns(c):
    titulo('SNS: tema de alertas')
    arn = c['sns'].create_topic(Name=SNS_TOPIC, Tags=tags_lista())['TopicArn']  # idempotente
    print(f'Tema: {arn}')
    if ALERT_EMAIL:
        c['sns'].subscribe(TopicArn=arn, Protocol='email', Endpoint=ALERT_EMAIL)
        print(f'Suscripción enviada a {ALERT_EMAIL}: hay que confirmarla desde el correo')
    else:
        print('Sin FLEETLOGIX_ALERT_EMAIL en el .env: el tema queda sin suscriptores')
    return arn


def crear_bucket_s3(c, acct):
    titulo('S3: bucket de históricos')
    bucket = f'{S3_BUCKET_PREFIX}-{acct}'
    try:
        if AWS_REGION == 'us-east-1':          # us-east-1 no acepta LocationConstraint
            c['s3'].create_bucket(Bucket=bucket)
        else:
            c['s3'].create_bucket(Bucket=bucket,
                                  CreateBucketConfiguration={'LocationConstraint': AWS_REGION})
        print(f'Bucket creado: {bucket}')
    except Exception as e:
        if codigo_error(e) != 'BucketAlreadyOwnedByYou':
            raise
        print(f'El bucket ya existe: {bucket}')

    c['s3'].put_public_access_block(Bucket=bucket, PublicAccessBlockConfiguration={
        'BlockPublicAcls': True, 'IgnorePublicAcls': True,
        'BlockPublicPolicy': True, 'RestrictPublicBuckets': True})
    c['s3'].put_bucket_encryption(Bucket=bucket, ServerSideEncryptionConfiguration={
        'Rules': [{'ApplyServerSideEncryptionByDefault': {'SSEAlgorithm': 'AES256'},
                   'BucketKeyEnabled': True}]})
    c['s3'].put_bucket_lifecycle_configuration(Bucket=bucket,
                                               LifecycleConfiguration={'Rules': S3_LIFECYCLE})
    c['s3'].put_bucket_tagging(Bucket=bucket, Tagging={'TagSet': tags_lista()})
    print('Acceso público bloqueado, encriptación SSE-S3 y ciclo de vida configurados')
    return bucket


def crear_tablas_dynamodb(c):
    titulo('DynamoDB: tablas de estado actual')
    for t in DYNAMO_TABLES:
        llaves = [{'AttributeName': t['pk'], 'KeyType': 'HASH'}]
        atributos = [{'AttributeName': t['pk'], 'AttributeType': 'S'}]
        if t['sk']:
            llaves.append({'AttributeName': t['sk'], 'KeyType': 'RANGE'})
            atributos.append({'AttributeName': t['sk'], 'AttributeType': 'S'})
        try:
            c['dynamodb'].create_table(TableName=t['TableName'], KeySchema=llaves,
                                       AttributeDefinitions=atributos,
                                       BillingMode='PAY_PER_REQUEST', Tags=tags_lista())
            print(f"Tabla creada: {t['TableName']}")
        except Exception as e:
            if codigo_error(e) != 'ResourceInUseException':
                raise
            print(f"La tabla ya existe: {t['TableName']}")

    for t in DYNAMO_TABLES:
        c['dynamodb'].get_waiter('table_exists').wait(TableName=t['TableName'])
        if t['ttl']:
            try:
                c['dynamodb'].update_time_to_live(TableName=t['TableName'], TimeToLiveSpecification={
                    'Enabled': True, 'AttributeName': t['ttl']})
            except Exception as e:
                if 'already enabled' not in str(e):
                    raise
        if t['pitr']:
            c['dynamodb'].update_continuous_backups(TableName=t['TableName'],
                PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': True})
    print('TTL y recuperación a un punto en el tiempo (PITR) configurados')


def crear_rds(c):
    titulo('RDS: PostgreSQL administrado')
    password = os.getenv('FLEETLOGIX_RDS_PASSWORD', '')
    if len(password) < 12:
        sys.exit('Defina FLEETLOGIX_RDS_PASSWORD en el .env (mínimo 12 caracteres; '
                 'RDS no acepta / \' " @ ni espacios)')
    try:
        c['rds'].create_db_instance(**RDS_CONFIG, MasterUserPassword=password, Tags=tags_lista())
        print(f"Creando {RDS_CONFIG['DBInstanceIdentifier']} (tarda ~10-15 minutos)...")
    except Exception as e:
        if codigo_error(e) != 'DBInstanceAlreadyExists':
            raise
        print(f"La instancia ya existe: {RDS_CONFIG['DBInstanceIdentifier']}")


def crear_roles_iam(c, acct, bucket, topic):
    titulo('IAM: un rol por Lambda con permisos mínimos')
    confianza = {'Version': '2012-10-17', 'Statement': [{
        'Effect': 'Allow', 'Principal': {'Service': 'lambda.amazonaws.com'}, 'Action': 'sts:AssumeRole'}]}
    roles = {}
    for fn in LAMBDAS:
        nombre = f'{fn}-role'
        try:
            arn = c['iam'].create_role(RoleName=nombre, AssumeRolePolicyDocument=json.dumps(confianza),
                                       Description=f'Rol de {fn} (FleetLogix)', Tags=tags_lista())['Role']['Arn']
        except Exception as e:
            if codigo_error(e) != 'EntityAlreadyExists':
                raise
            arn = c['iam'].get_role(RoleName=nombre)['Role']['Arn']
        # Escribir en CloudWatch Logs (lo necesita toda Lambda)
        c['iam'].attach_role_policy(RoleName=nombre, PolicyArn=(
            'arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole'))
        # Solo las acciones y recursos que usa esta función
        c['iam'].put_role_policy(RoleName=nombre, PolicyName=f'{fn}-permisos',
                                 PolicyDocument=json.dumps(politica_lambda(fn, acct, bucket, topic)))
        roles[fn] = arn
        print(f'{nombre}: {", ".join(a for acc, _ in LAMBDAS[fn]["permisos"] for a in acc)}')
    return roles


def zip_lambda(archivo):
    """Empaqueta un archivo .py en un zip en memoria (lo que pide Lambda)."""
    buffer = BytesIO()
    with zipfile.ZipFile(buffer, 'w', zipfile.ZIP_DEFLATED) as z:
        z.write(LAMBDA_DIR / archivo, arcname=archivo)
    return buffer.getvalue()


def desplegar_lambdas(c, roles, bucket, topic):
    titulo('Lambda: 4 funciones')
    arns = {}
    for fn, cfg in LAMBDAS.items():
        codigo = zip_lambda(cfg['archivo'])
        variables = {k: reemplazar(v, {'bucket': bucket, 'topic': topic}) for k, v in cfg['env'].items()}
        params = dict(FunctionName=fn, Runtime=LAMBDA_RUNTIME, Role=roles[fn],
                      Handler=cfg['archivo'].replace('.py', '.lambda_handler'),
                      Timeout=cfg['timeout'], MemorySize=cfg['memoria'],
                      Environment={'Variables': variables}, Tags=TAGS)
        for intento in range(6):
            try:
                arn = c['lambda'].create_function(Code={'ZipFile': codigo}, Architectures=[LAMBDA_ARCH],
                                                  **params)['FunctionArn']
                print(f'Creada: {fn}')
                break
            except Exception as e:
                if codigo_error(e) == 'ResourceConflictException':          # ya existe: actualizar
                    c['lambda'].update_function_code(FunctionName=fn, ZipFile=codigo,
                                                     Architectures=[LAMBDA_ARCH])
                    c['lambda'].get_waiter('function_updated_v2').wait(FunctionName=fn)
                    params.pop('Tags')
                    arn = c['lambda'].update_function_configuration(**params)['FunctionArn']
                    print(f'Actualizada: {fn}')
                    break
                if codigo_error(e) == 'InvalidParameterValueException' and 'role' in str(e).lower():
                    time.sleep(10)          # el rol recién creado tarda unos segundos en propagarse
                    continue
                raise
        else:
            sys.exit(f'No se pudo crear {fn}: el rol IAM no estuvo listo a tiempo')
        arns[fn] = arn
        grupo = f'/aws/lambda/{fn}'
        try:
            c['logs'].create_log_group(logGroupName=grupo)
        except Exception as e:
            if codigo_error(e) != 'ResourceAlreadyExistsException':
                raise
        c['logs'].put_retention_policy(logGroupName=grupo, retentionInDays=LOG_RETENTION_DAYS)
    return arns


def crear_api(c, acct, lambdas):
    titulo('API Gateway: HTTP API')
    existentes = [a for a in c['apigatewayv2'].get_apis().get('Items', []) if a['Name'] == API_NAME]
    if existentes:
        api = existentes[0]
        print(f'La API ya existe: {api["ApiEndpoint"]}')
        return api['ApiId'], api['ApiEndpoint']
    api = c['apigatewayv2'].create_api(Name=API_NAME, ProtocolType='HTTP', Tags=TAGS,
                                       Description='Entrada de la app de conductores de FleetLogix')
    api_id = api['ApiId']
    for fn, cfg in LAMBDAS.items():
        if not cfg['disparador'].startswith('POST'):
            continue
        integracion = c['apigatewayv2'].create_integration(
            ApiId=api_id, IntegrationType='AWS_PROXY', IntegrationUri=lambdas[fn],
            PayloadFormatVersion='2.0')
        c['apigatewayv2'].create_route(ApiId=api_id, RouteKey=cfg['disparador'],
                                       Target=f"integrations/{integracion['IntegrationId']}")
        ruta = cfg['disparador'].split(' ', 1)[1]
        try:
            c['lambda'].add_permission(
                FunctionName=fn, StatementId='apigateway-invoke', Action='lambda:InvokeFunction',
                Principal='apigateway.amazonaws.com',
                SourceArn=f'arn:aws:execute-api:{AWS_REGION}:{acct}:{api_id}/*/POST{ruta}')
        except Exception as e:
            if codigo_error(e) != 'ResourceConflictException':     # el permiso ya existía
                raise
        print(f"{cfg['disparador']:<26} -> {fn}")
    c['apigatewayv2'].create_stage(ApiId=api_id, StageName='$default', AutoDeploy=True,
                                   DefaultRouteSettings=API_THROTTLING)
    print(f"URL: {api['ApiEndpoint']}")
    return api_id, api['ApiEndpoint']


def programar_archivo(c, lambda_arn):
    titulo('EventBridge: archivo diario en S3')
    regla = c['events'].put_rule(Name=ARCHIVE_RULE, ScheduleExpression=ARCHIVE_SCHEDULE, State='ENABLED',
                                 Description='Archiva en S3 el histórico del día anterior (01:00 Colombia)')
    c['events'].put_targets(Rule=ARCHIVE_RULE, Targets=[{'Id': 'archivar', 'Arn': lambda_arn}])
    try:
        c['lambda'].add_permission(FunctionName='fleetlogix-archivar-historico', StatementId='eventbridge-invoke',
                                   Action='lambda:InvokeFunction', Principal='events.amazonaws.com',
                                   SourceArn=regla['RuleArn'])
    except Exception as e:
        if codigo_error(e) != 'ResourceConflictException':     # el permiso ya existía
            raise
    print(f'{ARCHIVE_RULE}: {ARCHIVE_SCHEDULE}')


def crear_alarmas(c, topic, api_id):
    titulo('CloudWatch: alarmas')
    for a in ALARMAS:
        dims = [{'Name': k, 'Value': reemplazar(v, {'api_id': api_id})} for k, v in a['dims'].items()]
        c['cloudwatch'].put_metric_alarm(
            AlarmName=a['nombre'], AlarmDescription=a['por_que'], Namespace=a['namespace'],
            MetricName=a['metrica'], Dimensions=dims, Statistic=a['estadistica'], Period=a['periodo'],
            EvaluationPeriods=a['evaluaciones'], Threshold=a['umbral'], ComparisonOperator=a['comparacion'],
            TreatMissingData='notBreaching', AlarmActions=[topic], OKActions=[topic])
        print(f"{a['nombre']}: {a['por_que']}")


def crear():
    c = clientes()
    acct = c['sts'].get_caller_identity()['Account']
    print(f'Cuenta AWS {acct}, región {AWS_REGION}')

    topic = crear_tema_sns(c)
    bucket = crear_bucket_s3(c, acct)
    crear_tablas_dynamodb(c)
    crear_rds(c)                              # tarda; mientras tanto se crea lo demás
    roles = crear_roles_iam(c, acct, bucket, topic)
    lambdas = desplegar_lambdas(c, roles, bucket, topic)
    api_id, url = crear_api(c, acct, lambdas)
    programar_archivo(c, lambdas['fleetlogix-archivar-historico'])
    crear_alarmas(c, topic, api_id)

    titulo('Esperando a que RDS esté disponible...')
    c['rds'].get_waiter('db_instance_available').wait(
        DBInstanceIdentifier=RDS_CONFIG['DBInstanceIdentifier'], WaiterConfig={'Delay': 30, 'MaxAttempts': 60})
    endpoint = c['rds'].describe_db_instances(
        DBInstanceIdentifier=RDS_CONFIG['DBInstanceIdentifier'])['DBInstances'][0]['Endpoint']['Address']
    print(f'RDS disponible: {endpoint}')

    config = {'region': AWS_REGION, 'cuenta': acct, 'creado': datetime.now().isoformat(timespec='seconds'),
              'rds_endpoint': endpoint, 's3_bucket': bucket, 'sns_topic': topic, 'api_url': url,
              'lambdas': lambdas, 'tablas_dynamodb': [t['TableName'] for t in DYNAMO_TABLES]}
    ruta = guardar_json('aws_config.json', config)
    titulo('INFRAESTRUCTURA CREADA')
    print(f'Configuración guardada en {ruta.relative_to(PROJECT_ROOT)}')
    print('Siguientes pasos: 1) migrar  2) sincronizar  3) probar la API con Postman')


# =====================================================
# MODO MIGRAR (PostgreSQL local -> RDS)
# =====================================================

TABLAS_FLEETLOGIX = ['vehicles', 'drivers', 'routes', 'trips', 'deliveries', 'maintenance']


def endpoint_rds():
    import boto3
    rds = boto3.client('rds', region_name=AWS_REGION)
    return rds.describe_db_instances(
        DBInstanceIdentifier=RDS_CONFIG['DBInstanceIdentifier'])['DBInstances'][0]['Endpoint']['Address']


def programa_pg(nombre):
    """Ruta de pg_dump / pg_restore (PATH o carpeta PG_BIN del .env)."""
    carpeta = os.getenv('PG_BIN', '')
    ruta = shutil.which(nombre, path=carpeta or None) or shutil.which(nombre)
    if not ruta:
        sys.exit(f'No se encontró {nombre}. Agregue la carpeta bin de PostgreSQL al PATH o defina PG_BIN '
                 r'en el .env (por ejemplo C:\Program Files\PostgreSQL\18\bin)')
    return ruta


def conteos(conexion):
    with conexion.cursor() as cur:
        resultado = {}
        for tabla in TABLAS_FLEETLOGIX:
            cur.execute(f'SELECT COUNT(*) FROM {tabla}')
            resultado[tabla] = cur.fetchone()[0]
        return resultado


def migrar():
    import boto3
    import psycopg2
    import psycopg2.extensions

    host = os.getenv('FLEETLOGIX_RDS_ENDPOINT') or endpoint_rds()
    rds_user, rds_pass = RDS_CONFIG['MasterUsername'], os.getenv('FLEETLOGIX_RDS_PASSWORD', '')
    titulo('Antes de migrar')
    print('RDS es privada. Para migrar desde este PC, de forma TEMPORAL:\n'
          '  1. RDS > fleetlogix-db > Modificar > Acceso público: Sí (aplicar inmediatamente)\n'
          '  2. Grupo de seguridad de la instancia: regla de entrada PostgreSQL (5432) solo para "Mi IP"\n'
          'Al terminar, deshacer ambos cambios.')
    input('Presione Enter cuando esté listo (Ctrl+C para cancelar)... ')

    dump = PROJECT_ROOT / 'fleetlogix.dump'     # está en .gitignore: no se sube
    env_local = {**os.environ, 'PGPASSWORD': LOCAL_PG['password']}
    env_rds = {**os.environ, 'PGPASSWORD': rds_pass, 'PGSSLMODE': 'require'}

    titulo('1. Exportar la base local (pg_dump)')
    subprocess.run([programa_pg('pg_dump'), '-h', LOCAL_PG['host'], '-p', str(LOCAL_PG['port']),
                    '-U', LOCAL_PG['user'], '-d', LOCAL_PG['database'],
                    '--format=custom', '--no-owner', '--no-privileges', '-f', str(dump)],
                   env=env_local, check=True)
    print(f'{dump.name}: {dump.stat().st_size / 1024 ** 2:.1f} MB')

    titulo('2. Crear la base en RDS')
    admin = psycopg2.connect(host=host, port=5432, dbname='postgres', user=rds_user,
                             password=rds_pass, sslmode='require')
    admin.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)   # CREATE DATABASE no va en transacción
    with admin.cursor() as cur:
        cur.execute('SELECT 1 FROM pg_database WHERE datname = %s', (RDS_DATABASE,))
        if cur.fetchone():
            sys.exit(f'La base {RDS_DATABASE} ya existe en RDS. Bórrela antes de volver a migrar.')
        cur.execute(f'CREATE DATABASE {RDS_DATABASE}')
    admin.close()
    print(f'Base {RDS_DATABASE} creada')

    titulo('3. Restaurar en RDS (pg_restore)')
    subprocess.run([programa_pg('pg_restore'), '-h', host, '-p', '5432', '-U', rds_user,
                    '-d', RDS_DATABASE, '--no-owner', '--no-privileges', '--exit-on-error',
                    '--jobs', '2', str(dump)], env=env_rds, check=True)

    titulo('4. Validar: conteos local vs RDS')
    local = psycopg2.connect(**LOCAL_PG)
    nube = psycopg2.connect(host=host, port=5432, dbname=RDS_DATABASE, user=rds_user,
                            password=rds_pass, sslmode='require')
    nube.autocommit = True
    with nube.cursor() as cur:
        cur.execute('ANALYZE')                   # estadísticas para el planificador (usa los índices del Avance 2)
    c_local, c_nube = conteos(local), conteos(nube)
    local.close()
    nube.close()
    ok = c_local == c_nube
    for tabla in TABLAS_FLEETLOGIX:
        marca = 'OK' if c_local[tabla] == c_nube[tabla] else 'DIFERENTE'
        print(f'{tabla:<12} local {c_local[tabla]:>9,}  RDS {c_nube[tabla]:>9,}  {marca}')
    print(f"Total        local {sum(c_local.values()):>9,}  RDS {sum(c_nube.values()):>9,}")

    snapshot = None
    if ok:
        titulo('5. Snapshot de la base ya migrada')
        snapshot = f"fleetlogix-post-migracion-{datetime.now():%Y%m%d%H%M}"
        boto3.client('rds', region_name=AWS_REGION).create_db_snapshot(
            DBSnapshotIdentifier=snapshot, DBInstanceIdentifier=RDS_CONFIG['DBInstanceIdentifier'],
            Tags=tags_lista({'Type': 'Manual'}))
        print(f'Snapshot solicitado: {snapshot}')
    guardar_json('migracion.json', {'fecha': datetime.now().isoformat(timespec='seconds'), 'rds': host,
                                    'conteos_local': c_local, 'conteos_rds': c_nube,
                                    'coinciden': ok, 'snapshot': snapshot})
    print('\nRecuerde quitar el acceso público y la regla de su IP en el grupo de seguridad.')
    if not ok:
        sys.exit('Los conteos NO coinciden: revisar antes de usar RDS.')


# =====================================================
# MODO SINCRONIZAR (RDS -> DynamoDB)
# =====================================================

def sincronizar():
    from decimal import Decimal

    import boto3
    import psycopg2

    host = os.getenv('FLEETLOGIX_RDS_ENDPOINT') or endpoint_rds()
    conn = psycopg2.connect(host=host, port=5432, dbname=RDS_DATABASE, user=RDS_CONFIG['MasterUsername'],
                            password=os.getenv('FLEETLOGIX_RDS_PASSWORD', ''), sslmode='require')
    dynamodb = boto3.resource('dynamodb', region_name=AWS_REGION)

    titulo('routes_waypoints: puntos de las 50 rutas')
    with conn.cursor() as cur:
        cur.execute('SELECT route_id, route_code, origin_city, destination_city, distance_km FROM routes')
        rutas = cur.fetchall()
    with dynamodb.Table('routes_waypoints').batch_writer() as lote:
        for route_id, code, origen, destino, km in rutas:
            lote.put_item(Item={
                'route_id': str(route_id), 'route_code': code, 'origin_city': origen,
                'destination_city': destino, 'distance_km': Decimal(str(km)),
                'waypoints': [{'lat': Decimal(str(p['lat'])), 'lon': Decimal(str(p['lon']))}
                              for p in construir_waypoints(origen, destino)]})
    print(f'{len(rutas)} rutas cargadas')

    titulo('deliveries_status: entregas pendientes y de los últimos 30 días')
    with conn.cursor() as cur:
        cur.execute('''
            SELECT d.delivery_id, d.tracking_number, d.delivery_status, d.trip_id,
                   d.scheduled_datetime, d.delivered_datetime
            FROM deliveries d
            WHERE d.delivery_status = 'pending'
               OR d.scheduled_datetime >= (SELECT MAX(scheduled_datetime) FROM deliveries) - INTERVAL '30 days'
        ''')
        entregas = cur.fetchall()
    with dynamodb.Table('deliveries_status').batch_writer() as lote:
        for did, tracking, estado, trip, programada, entregada in entregas:
            item = {'delivery_id': str(did), 'tracking_number': tracking, 'status': estado,
                    'trip_id': str(trip), 'scheduled_datetime': programada.isoformat()}
            if entregada:
                item['delivered_datetime'] = entregada.isoformat()
            lote.put_item(Item=item)
    conn.close()
    print(f'{len(entregas):,} entregas cargadas')


# =====================================================
# MODO ELIMINAR
# =====================================================

def eliminar():
    if input('Esto BORRA toda la infraestructura de FleetLogix en AWS. Escriba ELIMINAR: ') != 'ELIMINAR':
        sys.exit('Cancelado')
    c = clientes()
    acct = c['sts'].get_caller_identity()['Account']

    def intentar(descripcion, funcion, **kwargs):
        try:
            funcion(**kwargs)
            print(f'Borrado: {descripcion}')
        except Exception as e:
            print(f'(omitido) {descripcion}: {codigo_error(e) or e}')

    intentar('alarmas', c['cloudwatch'].delete_alarms, AlarmNames=[a['nombre'] for a in ALARMAS])
    intentar('destino de la regla', c['events'].remove_targets, Rule=ARCHIVE_RULE, Ids=['archivar'])
    intentar(f'regla {ARCHIVE_RULE}', c['events'].delete_rule, Name=ARCHIVE_RULE)
    for api in c['apigatewayv2'].get_apis().get('Items', []):
        if api['Name'] == API_NAME:
            intentar(f'API {API_NAME}', c['apigatewayv2'].delete_api, ApiId=api['ApiId'])
    for fn in LAMBDAS:
        intentar(fn, c['lambda'].delete_function, FunctionName=fn)
        intentar(f'logs de {fn}', c['logs'].delete_log_group, logGroupName=f'/aws/lambda/{fn}')
        rol = f'{fn}-role'
        intentar(f'política de {rol}', c['iam'].delete_role_policy, RoleName=rol, PolicyName=f'{fn}-permisos')
        intentar(f'política básica de {rol}', c['iam'].detach_role_policy, RoleName=rol,
                 PolicyArn='arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole')
        intentar(rol, c['iam'].delete_role, RoleName=rol)
    intentar(f'tema {SNS_TOPIC}', c['sns'].delete_topic,
             TopicArn=f'arn:aws:sns:{AWS_REGION}:{acct}:{SNS_TOPIC}')
    for t in DYNAMO_TABLES:
        intentar(f"tabla {t['TableName']}", c['dynamodb'].delete_table, TableName=t['TableName'])

    bucket = f'{S3_BUCKET_PREFIX}-{acct}'
    try:
        for pagina in c['s3'].get_paginator('list_objects_v2').paginate(Bucket=bucket):
            objetos = [{'Key': o['Key']} for o in pagina.get('Contents', [])]
            if objetos:
                c['s3'].delete_objects(Bucket=bucket, Delete={'Objects': objetos})
        intentar(f'bucket {bucket}', c['s3'].delete_bucket, Bucket=bucket)
    except Exception as e:
        print(f'(omitido) bucket {bucket}: {codigo_error(e) or e}')

    final = f"fleetlogix-final-{datetime.now():%Y%m%d%H%M}"
    intentar(f"RDS {RDS_CONFIG['DBInstanceIdentifier']} (con snapshot final {final})",
             c['rds'].delete_db_instance, DBInstanceIdentifier=RDS_CONFIG['DBInstanceIdentifier'],
             SkipFinalSnapshot=False, FinalDBSnapshotIdentifier=final, DeleteAutomatedBackups=True)
    print('\nLos snapshots manuales se guardan (cobran almacenamiento): bórrelos en la consola si no los necesita.')


# =====================================================
# MAIN
# =====================================================

def main():
    modo = sys.argv[1].lower() if len(sys.argv) > 1 else 'plan'
    if modo not in MODOS:
        sys.exit(f'Modo no válido: {modo}. Use uno de: {", ".join(MODOS)}')
    print('FLEETLOGIX - Infraestructura AWS (Avance 4)')
    print('=' * 50)
    {'plan': plan, 'crear': crear, 'migrar': migrar, 'sincronizar': sincronizar, 'eliminar': eliminar}[modo]()


if __name__ == '__main__':
    main()
