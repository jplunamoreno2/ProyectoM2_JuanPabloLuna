"""
FleetLogix - Lambda 4: archivar el histórico del día en S3, organizado por fecha
================================================================================

Nombre en AWS:  fleetlogix-archivar-historico
Disparador:     EventBridge, todos los días a la 01:00 de Colombia
                (expresión cron(0 6 * * ? *), porque EventBridge usa hora UTC).
Lee:            tablas DynamoDB ``vehicle_tracking`` y ``alerts_history``.
Escribe:        bucket S3 de históricos, un archivo por tabla y por día:
                raw-data/<tabla>/year=AAAA/month=MM/day=DD/<tabla>_AAAAMMDD.jsonl
Permisos:       dynamodb:Scan sobre esas dos tablas y s3:PutObject solo en
                <bucket>/raw-data/*.

Esta función no existe en la plantilla del curso. La agregué porque la
presentación pide "S3: almacenar todos los datos históricos organizados por
fecha", y en la plantilla nadie escribía en S3: el script solo creaba carpetas
vacías y una regla que pasa los archivos a Glacier a los 90 días.

Por qué así:
* DynamoDB guarda el estado ACTUAL (rápido, pero caro para guardar años de
  historia). S3 guarda la HISTORIA (muy barato). Las filas de DynamoDB se
  borran solas a los 7 días (TTL) y antes de eso ya quedaron en S3.
* Las carpetas year=/month=/day= son el formato que entienden Amazon Athena y
  Snowflake (tablas externas) para leer solo los días que se consultan.
* Un archivo por día (y no uno por cada posición GPS) ahorra solicitudes PUT:
  ~1.9 millones de posiciones al mes serían 1.9 millones de PUT; así son 60.

Entrada (opcional): {"fecha": "2026-12-05"} para archivar un día específico.
Sin fecha, archiva el día anterior (hora de Colombia).
"""

import json
import os
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import boto3

BUCKET = os.environ.get('HISTORICOS_BUCKET', '')
TABLES = [t.strip() for t in os.environ.get('ARCHIVE_TABLES', 'vehicle_tracking,alerts_history').split(',') if t.strip()]
PREFIX = os.environ.get('ARCHIVE_PREFIX', 'raw-data')
COLOMBIA = timezone(timedelta(hours=-5))

dynamodb = boto3.resource('dynamodb')
s3 = boto3.client('s3')


def a_json(valor):
    if isinstance(valor, Decimal):
        return int(valor) if valor == valor.to_integral_value() else float(valor)
    return str(valor)


def log(nivel, **datos):
    print(json.dumps({'nivel': nivel, 'funcion': 'archivar-historico', **datos},
                     default=a_json, ensure_ascii=False))


def rango_utc(dia):
    """Inicio y fin (texto ISO en UTC) del día 'dia' en hora de Colombia."""
    inicio = datetime.combine(dia, time.min, tzinfo=COLOMBIA).astimezone(timezone.utc)
    fin = inicio + timedelta(days=1) - timedelta(milliseconds=1)
    return inicio.isoformat(timespec='milliseconds'), fin.isoformat(timespec='milliseconds')


def leer_dia(tabla, inicio, fin):
    """Todas las filas de la tabla cuyo timestamp cae en [inicio, fin]."""
    filas, params = [], {
        'FilterExpression': '#ts BETWEEN :ini AND :fin',
        'ExpressionAttributeNames': {'#ts': 'timestamp'},   # 'timestamp' es palabra reservada
        'ExpressionAttributeValues': {':ini': inicio, ':fin': fin},
    }
    while True:
        pagina = dynamodb.Table(tabla).scan(**params)
        filas.extend(pagina.get('Items', []))
        if 'LastEvaluatedKey' not in pagina:              # DynamoDB devuelve hasta 1 MB por página
            return filas
        params['ExclusiveStartKey'] = pagina['LastEvaluatedKey']


def clave_s3(tabla, dia):
    return (f'{PREFIX}/{tabla}/year={dia:%Y}/month={dia:%m}/day={dia:%d}/'
            f'{tabla}_{dia:%Y%m%d}.jsonl')


def lambda_handler(event, context):
    if not BUCKET:
        log('ERROR', error='HISTORICOS_BUCKET no está configurado')
        return {'statusCode': 500, 'body': json.dumps({'error': 'Falta el bucket de históricos'})}

    fecha = (event or {}).get('fecha') if isinstance(event, dict) else None
    try:
        dia = date.fromisoformat(fecha) if fecha else datetime.now(COLOMBIA).date() - timedelta(days=1)
    except ValueError:
        return {'statusCode': 400, 'body': json.dumps({'error': 'fecha debe tener formato AAAA-MM-DD'})}

    inicio, fin = rango_utc(dia)
    resumen = {'fecha': dia.isoformat(), 'bucket': BUCKET, 'archivos': []}
    try:
        for tabla in TABLES:
            filas = sorted(leer_dia(tabla, inicio, fin), key=lambda f: (str(f.get('vehicle_id')), f.get('timestamp', '')))
            if not filas:
                resumen['archivos'].append({'tabla': tabla, 'filas': 0, 'key': None})
                continue
            contenido = '\n'.join(json.dumps(f, default=a_json, ensure_ascii=False) for f in filas) + '\n'
            key = clave_s3(tabla, dia)
            s3.put_object(Bucket=BUCKET, Key=key, Body=contenido.encode('utf-8'),
                          ContentType='application/x-ndjson', ServerSideEncryption='AES256')
            resumen['archivos'].append({'tabla': tabla, 'filas': len(filas), 'key': key})
    except Exception as e:
        log('ERROR', fecha=dia.isoformat(), error=str(e))
        return {'statusCode': 500, 'body': json.dumps({'error': 'No se pudo archivar el día', 'fecha': dia.isoformat()})}

    log('INFO', **resumen)
    return {'statusCode': 200, 'body': json.dumps(resumen, ensure_ascii=False)}
