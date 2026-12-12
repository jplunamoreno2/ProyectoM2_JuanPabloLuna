"""
FleetLogix - Lambda 1: verificar si una entrega se completó
===========================================================

Nombre en AWS:  fleetlogix-verificar-entrega
Disparador:     API Gateway (HTTP API), ruta POST /deliveries/verify.
                La app del conductor la llama cuando marca una entrega, y el
                área de servicio al cliente la usa para consultar el estado.
Lee:            tabla DynamoDB ``deliveries_status`` (estado actual de cada entrega).
Permisos:       dynamodb:GetItem sobre esa tabla (nada más).

Entrada (JSON):
    {"delivery_id": "399997", "tracking_number": "FL202600399997"}
    ``tracking_number`` es opcional; si viene, se compara con el guardado.

Salida:
    200  la entrega existe: estado, si está completada y cuándo se entregó
    400  falta delivery_id o el cuerpo no es JSON
    404  la entrega no está en la tabla
    500  DynamoDB no respondió (el detalle queda en CloudWatch Logs)

Cambios frente a la plantilla del curso (A4-lambda_functions.py):
1. Lee los datos de una invocación directa Y de API Gateway. Por API Gateway
   los datos llegan como texto JSON dentro de event['body']; la plantilla solo
   leía event['delivery_id'], así que desde la app siempre respondía 400.
2. Convierte delivery_id a texto. La llave de la tabla es de tipo String ('S');
   en PostgreSQL delivery_id es un número, y un número daría ValidationException.
3. La plantilla leía tracking_number pero no lo usaba. En mi versión lo comparo con el
   guardado para detectar un número de guía equivocado.
4. Ante un error no devuelve el mensaje interno de AWS al cliente (lo registra
   en CloudWatch Logs y responde un mensaje genérico).
5. El nombre de la tabla viene de una variable de entorno y la función se llama
   ``lambda_handler``, el nombre que Lambda busca por defecto.
"""

import base64
import json
import os
from decimal import Decimal

import boto3

TABLE_NAME = os.environ.get('DELIVERIES_TABLE', 'deliveries_status')

# El cliente se crea fuera del handler: Lambda lo reutiliza entre invocaciones
dynamodb = boto3.resource('dynamodb')


def leer_evento(event):
    """Devuelve los datos de entrada como dict (o None si el JSON es inválido)."""
    if isinstance(event, dict) and 'body' in event:          # viene de API Gateway
        body = event.get('body') or '{}'
        if event.get('isBase64Encoded'):
            body = base64.b64decode(body).decode('utf-8')
        if isinstance(body, dict):
            return body
        try:
            return json.loads(body)
        except json.JSONDecodeError:
            return None
    return event if isinstance(event, dict) else {}           # invocación directa


def a_json(valor):
    """DynamoDB devuelve los números como Decimal; json no los sabe escribir."""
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
    # Todo lo que se imprime queda en CloudWatch Logs (/aws/lambda/<nombre>)
    print(json.dumps({'nivel': nivel, 'funcion': 'verificar-entrega', **datos},
                     default=a_json, ensure_ascii=False))


def lambda_handler(event, context):
    datos = leer_evento(event)
    if datos is None:
        return respuesta(400, {'error': 'El cuerpo de la petición no es JSON válido'})

    delivery_id = datos.get('delivery_id')
    if delivery_id in (None, ''):
        return respuesta(400, {'error': 'delivery_id es requerido'})
    delivery_id = str(delivery_id)
    tracking_enviado = datos.get('tracking_number')

    try:
        resultado = dynamodb.Table(TABLE_NAME).get_item(Key={'delivery_id': delivery_id})
    except Exception as e:
        log('ERROR', delivery_id=delivery_id, error=str(e))
        return respuesta(500, {'error': 'No se pudo consultar el estado de la entrega'})

    item = resultado.get('Item')
    if not item:
        log('INFO', delivery_id=delivery_id, resultado='no_encontrada')
        return respuesta(404, {'error': 'Entrega no encontrada', 'delivery_id': delivery_id})

    estado = item.get('status')
    cuerpo = {
        'delivery_id': delivery_id,
        'tracking_number': item.get('tracking_number'),
        'status': estado,
        'is_completed': estado == 'delivered',
        'delivered_datetime': item.get('delivered_datetime'),
    }
    if tracking_enviado:
        cuerpo['tracking_match'] = tracking_enviado == item.get('tracking_number')

    log('INFO', delivery_id=delivery_id, status=estado, is_completed=cuerpo['is_completed'])
    return respuesta(200, cuerpo)
