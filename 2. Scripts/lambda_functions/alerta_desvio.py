"""
FleetLogix - Lambda 3: alerta si un vehículo se desvía de su ruta
=================================================================

Nombre en AWS:  fleetlogix-alerta-desvio
Disparador:     API Gateway (HTTP API), ruta POST /tracking/location.
                La app envía la posición GPS del vehículo cada minuto.
Lee:            tabla DynamoDB ``routes_waypoints`` (puntos de cada ruta).
Escribe:        tabla DynamoDB ``alerts_history`` y tema SNS ``fleetlogix-alerts``
                (correo o SMS al equipo de operaciones).
Permisos:       dynamodb:GetItem (routes_waypoints), dynamodb:PutItem y Query
                (alerts_history), sns:Publish (solo ese tema).

Entrada (JSON):
    {"vehicle_id": "138", "driver_id": "134", "route_id": "49",
     "current_location": {"lat": 10.39, "lon": -75.48}}

Salida:
    200  si está desviado, a cuántos km de la ruta y si se envió la alerta
    400  faltan datos o la ubicación no es válida
    404  la ruta no existe en la tabla
    422  la ruta no tiene puntos cargados
    500  DynamoDB no respondió

Cambios frente a la plantilla del curso (A4-lambda_functions.py):
0. La plantilla fallaba en TODAS las llamadas al calcular la distancia: DynamoDB
   devuelve los puntos de la ruta como Decimal y la app envía la posición como
   float; restar Decimal - float da TypeError. En mi versión todo se convierte a float
   para calcular (leer_punto) y a Decimal para guardar.
1. La plantilla guardaba la alerta con floats (coordenadas y km de desvío):
   put_item fallaba con "Float types are not supported". Además ese put_item
   iba DESPUÉS de sns.publish: aun con un tema SNS real, el correo salía pero
   la alerta no quedaba en el historial. Decidí convertirlos a Decimal y guardar
   primero la alerta, después notificar.
2. El ARN del tema SNS estaba escrito en el código con una cuenta de ejemplo
   (123456789012), y ningún script creaba ese tema. Aquí viene de la variable
   de entorno SNS_TOPIC_ARN (06_aws_setup.py crea el tema).
3. La plantilla medía la distancia a los PUNTOS de la ruta. Si los puntos están
   cada 50 km, un camión en plena carretera, a mitad de camino entre dos
   puntos, queda a ~25 km del más cercano y dispara una falsa alarma. Aquí se
   mide la distancia a los TRAMOS entre puntos consecutivos.
4. Con una ruta sin puntos, la plantilla calculaba una distancia infinita,
   marcaba desvío y fallaba al escribir "Infinity". Aquí responde 422.
5. La app envía una posición por minuto: un camión desviado una hora habría
   generado 60 correos. Aquí, si ya se avisó por ese vehículo en los últimos
   ALERT_COOLDOWN_MIN minutos (15 por defecto), la alerta se registra pero no
   se vuelve a notificar.
6. route_id y vehicle_id se convierten a texto (las llaves de las tablas son
   String) y el umbral de 5 km es configurable (DEVIATION_THRESHOLD_KM).
"""

import base64
import json
import math
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import boto3

ROUTES_TABLE = os.environ.get('ROUTES_TABLE', 'routes_waypoints')
ALERTS_TABLE = os.environ.get('ALERTS_TABLE', 'alerts_history')
SNS_TOPIC_ARN = os.environ.get('SNS_TOPIC_ARN', '')
DEVIATION_THRESHOLD_KM = float(os.environ.get('DEVIATION_THRESHOLD_KM', '5'))
ALERT_COOLDOWN_MIN = int(os.environ.get('ALERT_COOLDOWN_MIN', '15'))
ALERTS_TTL_DAYS = int(os.environ.get('ALERTS_TTL_DAYS', '90'))
EARTH_RADIUS_KM = 6371.0

dynamodb = boto3.resource('dynamodb')
sns = boto3.client('sns')


def leer_evento(event):
    """Devuelve los datos de entrada como dict (o None si el JSON es inválido)."""
    if isinstance(event, dict) and 'body' in event:
        body = event.get('body') or '{}'
        if event.get('isBase64Encoded'):
            body = base64.b64decode(body).decode('utf-8')
        if isinstance(body, dict):
            return body
        try:
            return json.loads(body)
        except json.JSONDecodeError:
            return None
    return event if isinstance(event, dict) else {}


def a_decimal(valor):
    """Convierte (también dentro de dicts y listas) los float a Decimal para DynamoDB."""
    return json.loads(json.dumps(valor), parse_float=Decimal)


def a_json(valor):
    if isinstance(valor, Decimal):
        return int(valor) if valor == valor.to_integral_value() else float(valor)
    return str(valor)


def respuesta(status, cuerpo):
    return {
        'statusCode': status,
        'headers': {'Content-Type': 'application/json'},
        'body': json.dumps(cuerpo, default=a_json, ensure_ascii=False),
    }


def log(nivel, **datos):
    print(json.dumps({'nivel': nivel, 'funcion': 'alerta-desvio', **datos},
                     default=a_json, ensure_ascii=False))


def leer_punto(punto):
    """{'lat': .., 'lon': ..} -> (lat, lon) como float, o None si no es válido."""
    try:
        lat, lon = float(punto['lat']), float(punto['lon'])
    except (TypeError, KeyError, ValueError):
        return None
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return None
    return lat, lon


def distancia_a_ruta_km(punto, waypoints):
    """
    Distancia mínima (km) del punto a la línea formada por los waypoints.

    Proyecta los puntos en un plano centrado en la posición del vehículo
    (x = este, y = norte, en km) y mide la distancia a cada tramo. La
    aproximación es muy buena para distancias de decenas de km, que es lo
    que importa para decidir un desvío de 5 km.
    """
    lat0 = math.radians(punto[0])

    def a_plano(p):
        x = math.radians(p[1] - punto[1]) * math.cos(lat0) * EARTH_RADIUS_KM
        y = math.radians(p[0] - punto[0]) * EARTH_RADIUS_KM
        return x, y

    puntos = [a_plano(w) for w in waypoints]
    if len(puntos) == 1:
        return math.hypot(*puntos[0])

    minima = float('inf')
    for (ax, ay), (bx, by) in zip(puntos, puntos[1:]):
        dx, dy = bx - ax, by - ay
        largo2 = dx * dx + dy * dy
        # t = posición (0 a 1) del punto del tramo más cercano al vehículo (origen)
        t = 0.0 if largo2 == 0 else max(0.0, min(1.0, -(ax * dx + ay * dy) / largo2))
        minima = min(minima, math.hypot(ax + t * dx, ay + t * dy))
    return minima


def alerta_reciente(tabla, vehicle_id, ahora):
    """True si ya se notificó un desvío de este vehículo hace menos de ALERT_COOLDOWN_MIN."""
    if ALERT_COOLDOWN_MIN <= 0:
        return False
    ultima = tabla.query(
        KeyConditionExpression='vehicle_id = :v',
        ExpressionAttributeValues={':v': vehicle_id},
        ScanIndexForward=False,      # de la más reciente a la más antigua
        Limit=1,
    ).get('Items', [])
    if not ultima or not ultima[0].get('notified'):
        return False
    hace = ahora - datetime.fromisoformat(ultima[0]['timestamp'])
    return hace < timedelta(minutes=ALERT_COOLDOWN_MIN)


def lambda_handler(event, context):
    datos = leer_evento(event)
    if datos is None:
        return respuesta(400, {'error': 'El cuerpo de la petición no es JSON válido'})

    vehicle_id, route_id = datos.get('vehicle_id'), datos.get('route_id')
    ubicacion = leer_punto(datos.get('current_location'))
    if vehicle_id in (None, '') or route_id in (None, '') or ubicacion is None:
        return respuesta(400, {'error': 'Se requieren vehicle_id, route_id y current_location '
                                        'con lat (-90 a 90) y lon (-180 a 180)'})
    vehicle_id, route_id = str(vehicle_id), str(route_id)
    driver_id = str(datos['driver_id']) if datos.get('driver_id') is not None else None

    try:
        ruta = dynamodb.Table(ROUTES_TABLE).get_item(Key={'route_id': route_id}).get('Item')
        if not ruta:
            return respuesta(404, {'error': 'Ruta no encontrada', 'route_id': route_id})
        waypoints = [p for p in (leer_punto(w) for w in ruta.get('waypoints', [])) if p]
        if not waypoints:
            return respuesta(422, {'error': 'La ruta no tiene puntos cargados', 'route_id': route_id})

        desvio_km = round(distancia_a_ruta_km(ubicacion, waypoints), 2)
        desviado = desvio_km > DEVIATION_THRESHOLD_KM
        notificado = False

        if desviado:
            ahora = datetime.now(timezone.utc)
            tabla_alertas = dynamodb.Table(ALERTS_TABLE)
            notificar = bool(SNS_TOPIC_ARN) and not alerta_reciente(tabla_alertas, vehicle_id, ahora)
            alerta = {
                'vehicle_id': vehicle_id,
                'timestamp': ahora.isoformat(timespec='milliseconds'),
                'driver_id': driver_id,
                'route_id': route_id,
                'deviation_km': desvio_km,
                'threshold_km': DEVIATION_THRESHOLD_KM,
                'current_location': {'lat': ubicacion[0], 'lon': ubicacion[1]},
                'alert_type': 'ROUTE_DEVIATION',
                'notified': notificar,
                'expires_at': int((ahora + timedelta(days=ALERTS_TTL_DAYS)).timestamp()),
            }
            # 1) primero queda en el historial...
            tabla_alertas.put_item(Item=a_decimal(alerta))
            # 2) ...después se avisa al equipo de operaciones
            if notificar:
                sns.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject='FleetLogix: desvío de ruta detectado',
                    Message=json.dumps(alerta, ensure_ascii=False, indent=2),
                )
                notificado = True
            elif not SNS_TOPIC_ARN:
                log('WARNING', mensaje='SNS_TOPIC_ARN no está configurado; la alerta no se notificó')
    except Exception as e:
        log('ERROR', vehicle_id=vehicle_id, route_id=route_id, error=str(e))
        return respuesta(500, {'error': 'No se pudo evaluar el desvío'})

    log('INFO', vehicle_id=vehicle_id, route_id=route_id, deviation_km=desvio_km,
        is_deviated=desviado, alert_sent=notificado)
    return respuesta(200, {
        'vehicle_id': vehicle_id,
        'route_id': route_id,
        'is_deviated': desviado,
        'deviation_km': desvio_km,
        'threshold_km': DEVIATION_THRESHOLD_KM,
        'alert_sent': notificado,
    })
