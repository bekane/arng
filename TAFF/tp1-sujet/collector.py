"""Mini collecteur MQTT -> InfluxDB pour le TP."""

import json
import os
import time

from influxdb_client import InfluxDBClient, Point, WritePrecision
from paho.mqtt.client import Client

BROKER = os.environ.get("BROKER_HOST", "localhost")
BROKER_PORT = int(os.environ.get("BROKER_PORT", "1883"))
TOPIC = os.environ.get("MQTT_TOPIC", "entrepot/+/+/v1/#")
INFLUX_URL = os.environ.get("INFLUX_URL", "http://localhost:8086")
INFLUX_TOKEN = os.environ.get("INFLUX_TOKEN", "dev-token")
INFLUX_ORG = os.environ.get("INFLUX_ORG", "ares")
BUCKET = os.environ.get("INFLUX_BUCKET", "entrepot")

client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
query_api = client.query_api()
write_api = client.write_api()


def on_message(mqtt_client, userdata, message):
    try:
        payload = json.loads(message.payload.decode("utf-8"))
    except json.JSONDecodeError:
        return

    print("Got new message !! ")

    zone = payload.get("zone", "unknown")
    sensor = payload.get("sensor", "thermo")
    message_id = payload.get("message_id") or f"{zone}-{payload.get('timestamp', time.time())}"

    # Vérifie l'existence récente (évite les doublons QoS 1/2)
    query = f"""
from(bucket: "{BUCKET}")
  |> range(start: -5m)
  |> filter(fn: (r) => r["_measurement"] == "telemetrie")
  |> filter(fn: (r) => r["message_id"] == "{message_id}")
  |> limit(n: 1)
"""
    tables = query_api.query(query)
    if tables and tables[0].records:
        return

    timestamp = int(payload.get("timestamp", time.time()))
    point = (
        Point("telemetrie")
        .tag("zone", zone)
        .tag("sensor", sensor)
        .tag("message_id", message_id)
        .field("temp", float(payload.get("temp", 0.0)))
        .field("hum", float(payload.get("hum", 0.0)))
        .field("alert_level", payload.get("alert_level", "normal"))
        .time(timestamp, WritePrecision.S)
    )
    write_api.write(bucket=BUCKET, org=INFLUX_ORG, record=point)


def main():
    mqtt = Client(client_id="tp-collector")
    mqtt.on_message = on_message
    mqtt.connect(BROKER, BROKER_PORT, keepalive=60)
    mqtt.subscribe(TOPIC, qos=1)
    mqtt.loop_forever()


if __name__ == "__main__":
    main()
