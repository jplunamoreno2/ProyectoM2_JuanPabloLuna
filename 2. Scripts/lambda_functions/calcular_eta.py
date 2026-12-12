"""
FleetLogix - Lambda 2: calcular el tiempo estimado de llegada (ETA)
===================================================================

Nombre en AWS:  fleetlogix-calcular-eta
Disparador:     API Gateway (HTTP API), ruta POST /vehicles/eta.
                La app del conductor la llama cada 5 minutos mientras el viaje
                está en curso (y el despacho puede llamarla cuando quiera).
Escribe:        tabla DynamoDB ``vehicle_tracking`` (una fila por cálculo).
Permisos:       dynamodb:PutItem sobre esa tabla (nada más).

Entrada (JSON):
    {"vehicle_id": "138",
     "current_location": {"lat": 4.71, "lon": -74.07},
     "destination": {"lat": 6.24, "lon": -75.58},
     "current_speed_kmh": 55,           (opcional, por defecto 60)
     "trip_id": "100000"}               (opcional)

Salida:
    200  distancia que falta (km), ETA en hora UTC y de Colombia, minutos
    400  faltan datos o las coordenadas no son válidas
    500  DynamoDB no respondió

Cambios frente a la plantilla del curso (A4-lambda_functions.py):
1. La plantilla guardaba las coordenadas tal como llegan (números float).
   DynamoDB, usado desde boto3, no acepta float: put_item fallaba SIEMPRE con
   "Float types are not supported. Use Decimal types instead". Aquí todo
   número se convierte a Decimal antes de guardar.
2. La plantilla decía "Haversine simplificado" pero medía una línea recta
   contando 111 km por grado también en longitud. Decidí usar la fórmula de
   Haversine real (distancia sobre la esfera terrestre). Sigue siendo distancia
   en línea recta: la de la carretera es mayor (ver ``ROAD_FACTOR``).
3. Lee los datos de una invocación directa Y de API Gateway (event['body']).
4. Valida que las coordenadas sean números en rango y que la velocidad no sea
   negativa.
5. Usa hora UTC (la del servidor de Lambda) y devuelve también la hora de
   Colombia (UTC-5, sin horario de verano).
6. Cada fila guarda ``expires_at``: DynamoDB la borra sola a los 7 días (TTL).
   El histórico se archiva antes en S3 (Lambda 4), así la tabla no crece.
7. La plantilla decía que esta función corre "cada 5 minutos con EventBridge
   para todos los vehículos", pero el código atiende un solo vehículo por
   llamada. Aquí la llama la app de cada vehículo, que es quien conoce su
   posición.
"""

import base64
import json
import math
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import boto3

TABLE_NAME = os.environ.get('TRACKING_TABLE', 'vehicle_tracking')
DEFAULT_SPEED_KMH = float(os.environ.get('DEFAULT_SPEED_KMH', '60'))
# La carretera es más larga que la línea recta. 1.0 = sin corrección.
# El notebook del Avance 4 calcula el factor real con las 50 rutas de FleetLogix.
ROAD_FACTOR = float(os.environ.get('ROAD_FACTOR', '1.0'))
TTL_DAYS = int(os.environ.get('TRACKING_TTL_DAYS', '7'))
EARTH_RADIUS_KM = 6371.0
COLOMBIA = timezone(timedelta(hours=-5))

dynamodb = boto3.resource('dynamodb')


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


def respuesta(status, cuerpo):
    return {
        'statusCode': status,
        'headers': {'Content-Type': 'application/json'},
        'body': json.dumps(cuerpo, ensure_ascii=False),
    }


def log(nivel, **datos):
    print(json.dumps({'nivel': nivel, 'funcion': 'calcular-eta', **datos}, ensure_ascii=False))


def leer_punto(punto):
    """{'lat': .., 'lon': ..} -> (lat, lon) como float, o None si no es válido."""
    try:
        lat, lon = float(punto['lat']), float(punto['lon'])
    except (TypeError, KeyError, ValueError):
        return None
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return None
    return lat, lon


def haversine_km(a, b):
    """Distancia en km entre dos puntos (lat, lon) sobre la superficie de la Tierra."""
    lat1, lon1, lat2, lon2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = (math.sin((lat2 - lat1) / 2) ** 2
         + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2)
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(h))


def lambda_handler(event, context):
    datos = leer_evento(event)
    if datos is None:
        return respuesta(400, {'error': 'El cuerpo de la petición no es JSON válido'})

    vehicle_id = datos.get('vehicle_id')
    actual = leer_punto(datos.get('current_location'))
    destino = leer_punto(datos.get('destination'))
    if vehicle_id in (None, '') or actual is None or destino is None:
        return respuesta(400, {'error': 'Se requieren vehicle_id, current_location y destination '
                                        'con lat (-90 a 90) y lon (-180 a 180)'})
    try:
        velocidad = float(datos.get('current_speed_kmh', DEFAULT_SPEED_KMH))
    except (TypeError, ValueError):
        return respuesta(400, {'error': 'current_speed_kmh debe ser un número'})
    if velocidad < 0:
        return respuesta(400, {'error': 'current_speed_kmh no puede ser negativa'})

    distancia_km = round(haversine_km(actual, destino) * ROAD_FACTOR, 2)
    ahora = datetime.now(timezone.utc)

    if velocidad > 0:
        minutos = round(distancia_km / velocidad * 60)
        eta = ahora + timedelta(minutes=minutos)
        eta_utc, eta_col = eta.isoformat(timespec='seconds'), eta.astimezone(COLOMBIA).isoformat(timespec='seconds')
    else:                                   # vehículo detenido: no hay ETA
        minutos, eta_utc, eta_col = None, None, None

    registro = {
        'vehicle_id': str(vehicle_id),
        'timestamp': ahora.isoformat(timespec='milliseconds'),
        'trip_id': str(datos['trip_id']) if datos.get('trip_id') is not None else None,
        'current_location': {'lat': actual[0], 'lon': actual[1]},
        'destination': {'lat': destino[0], 'lon': destino[1]},
        'current_speed_kmh': velocidad,
        'distance_remaining_km': distancia_km,
        'estimated_minutes': minutos,
        'eta': eta_utc,
        'expires_at': int((ahora + timedelta(days=TTL_DAYS)).timestamp()),
    }

    try:
        dynamodb.Table(TABLE_NAME).put_item(Item=a_decimal(registro))
    except Exception as e:
        log('ERROR', vehicle_id=str(vehicle_id), error=str(e))
        return respuesta(500, {'error': 'No se pudo guardar el cálculo de ETA'})

    log('INFO', vehicle_id=str(vehicle_id), distance_remaining_km=distancia_km, estimated_minutes=minutos)
    return respuesta(200, {
        'vehicle_id': str(vehicle_id),
        'distance_remaining_km': distancia_km,
        'estimated_minutes': minutos,
        'eta_utc': eta_utc or 'No disponible (vehículo detenido)',
        'eta_colombia': eta_col or 'No disponible (vehículo detenido)',
    })
