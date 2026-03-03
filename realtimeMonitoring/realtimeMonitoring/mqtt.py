import paho.mqtt.client as mqtt
import json
import ssl
import os
import traceback
from datetime import timedelta
from realtimeGraph.models import Data
from realtimeGraph.views import (
    get_or_create_location,
    get_or_create_measurement,
    get_or_create_user,
    get_or_create_station,
    create_data,
)
from django.utils import timezone

# Dirección del bróker MQTT
broker_address = os.getenv("MQTT_HOST", "iotlab.virtual.uniandes.edu.co")
# Puerto del bróker MQTT
broker_port = int(os.getenv("MQTT_PORT", "8082"))
# Tópico a suscribir. '#' se refiere a todos los tópicos.
topic = "#"

mqtt_user = os.getenv("MQTT_USER", "uniandes")
mqtt_pass = os.getenv("MQTT_PASS", "*uniandesIOT2021!")
ca_cert = os.getenv("MQTT_CA_CERT", "/home/javos/ca.crt")

ACTUATOR_TOPIC_PREFIX = "actuador/led"
TEMP_THRESHOLD = float(os.getenv("TEMP_THRESHOLD", "28"))
TEMP_WINDOW_MINUTES = int(os.getenv("TEMP_WINDOW_MINUTES", "10"))

"""
Función que se ejecuta cada que llega un mensaje al tópico.
Recibe el mensaje con formato:
    {
        "variable1": mediciónVariable1,
        "variable2": mediciónVariable2
    }
en un tópico con formato:
    pais/estado/ciudad/usuario
    ej: colombia/cundinamarca/cajica/ja.avelino
A partir de esos datos almacena la medición en el sistema.
"""



def calc_avg_temp_last_minutes(station, minutes):
    cutoff = timezone.now() - timedelta(minutes=minutes)
    # base_time is hour-bucketed; include last 2 hours to be safe around hour boundary
    qs = Data.objects.filter(
        station=station,
        measurement__name__iexact="temperatura",
        base_time__gte=cutoff - timedelta(hours=2),
    )

    values = []
    for data in qs:
        for i, sec in enumerate(data.times):
            ts = data.base_time + timedelta(seconds=sec)
            if ts >= cutoff:
                values.append(data.values[i])

    if not values:
        return None
    return sum(values) / len(values)


def publish_actuator(client, user, turn_on):
    topic = f"{ACTUATOR_TOPIC_PREFIX}/{user}"
    payload = "ON" if turn_on else "OFF"
    client.publish(topic, payload, False)


def on_message(client, userdata, message):
    try:
        payload = message.payload.decode("utf-8")
        payloadJson = json.loads(payload)
        print("Message=", payloadJson)
        topic = message.topic.split("/")
        print(topic)
        user = topic[3]
        country = topic[0]
        state = topic[1]
        city = topic[2]
        if city == "ciudad":
            print("Se salta el registro por nombre incorrecto de ciudad")
            raise Exception("Ciudad incorrecta")
        user_obj = get_or_create_user(user)
        location_obj = get_or_create_location(city, state, country)

        for measure in payloadJson:
            variable = measure
            unit = "°C" if str(variable).lower() == "temperatura" else "%"
            variable_obj = get_or_create_measurement(variable, unit)
            sensor_obj = get_or_create_station(user_obj, location_obj)
            create_data(payloadJson[measure], sensor_obj, variable_obj)
            if str(variable).lower() == "temperatura":
                avg_temp = calc_avg_temp_last_minutes(sensor_obj, TEMP_WINDOW_MINUTES)
                if avg_temp is not None:
                    publish_actuator(client, user, avg_temp > TEMP_THRESHOLD)

    except Exception as e:
        print("Ocurrió un error procesando el paquete MQTT", e)
        traceback.print_exc()


print("MQTT Start")
client = mqtt.Client("")
print("Time: ", timezone.now())
client.on_message = on_message
client.tls_set(
    ca_certs=ca_cert,
    tls_version=ssl.PROTOCOL_TLSv1_2,
    cert_reqs=ssl.CERT_NONE,
)
client.username_pw_set(mqtt_user, mqtt_pass)
client.connect(broker_address, broker_port, 60)
client.subscribe(topic)
