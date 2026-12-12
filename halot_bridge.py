"""
Creality Halot-Mage S 14K to Home Assistant MQTT Discovery Bridge
Firmware Target: 2.311.07
"""

import asyncio
import json
import logging
import sys
import paho.mqtt.client as mqtt
import websockets

# ==============================================================================
# USER CONFIGURATION — REPLACE THESE PLACEHOLDERS WITH YOUR OWN VALUES
# ==============================================================================
PRINTER_IP = "YOUR_PRINTER_IP"          # e.g., "192.168.1.50"
PRINTER_PORT = 18188
PRINTER_TOKEN = "YOUR_STATIC_TOKEN"     # Base64 token extracted from Halot Box

MQTT_BROKER = "YOUR_MQTT_BROKER_IP"     # e.g., "192.168.1.100"
MQTT_PORT = 1883
MQTT_USER = "YOUR_MQTT_USERNAME"
MQTT_PASS = "YOUR_MQTT_PASSWORD"

BASE_TOPIC = "halot_mage_s"
DISCOVERY_PREFIX = "homeassistant"
POLL_INTERVAL = 5
# ==============================================================================

STATE_TOPIC = f"{BASE_TOPIC}/state"
AVAILABILITY_TOPIC = f"{BASE_TOPIC}/availability"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)

STATUS_MAP = {
    "PRINT_GENERAL": "Idle",
    "PRINT_PROCESSING": "Printing",
    "PRINT_ING": "Printing",
    "PRINTING": "Printing",
    "PRINT_PAUSE": "Paused",
    "PRINT_STOP": "Stopped",
    "PRINT_COMPLETE": "Complete",
}

DEVICE_INFO = {
    "identifiers": ["creality_halot_mage_s_14k"],
    "name": "Creality Halot-Mage S",
    "model": "Halot-Mage S 14K",
    "manufacturer": "Creality",
    "sw_version": "2.311.07",
}

SENSORS = {
    "status": {
        "name": "Print Status",
        "icon": "mdi:printer-3d",
        "val_tpl": "{{ value_json.status | default('unknown') }}",
    },
    "progress": {
        "name": "Print Progress",
        "unit": "%",
        "icon": "mdi:progress-clock",
        "val_tpl": "{{ value_json.progress | default(0) }}",
    },
    "current_layer": {
        "name": "Current Layer",
        "unit": "layers",
        "icon": "mdi:layers-triple",
        "val_tpl": "{{ value_json.current_layer | default(0) }}",
    },
    "total_layers": {
        "name": "Total Layers",
        "unit": "layers",
        "icon": "mdi:layers-triple-outline",
        "val_tpl": "{{ value_json.total_layers | default(0) }}",
    },
    "remaining_time": {
        "name": "Remaining Time",
        "unit": "s",
        "dev_cla": "duration",
        "icon": "mdi:timer-sand",
        "val_tpl": "{{ value_json.remaining_time | default(0) }}",
    },
    "filename": {
        "name": "Active File",
        "icon": "mdi:file-cad-box",
        "val_tpl": "{{ value_json.filename | default('unknown') }}",
    },
    "resin_used": {
        "name": "Resin Used",
        "unit": "mL",
        "icon": "mdi:bottle-tonic",
        "val_tpl": "{{ value_json.resin_used | default(0) }}",
    },
    "layer_thickness": {
        "name": "Layer Thickness",
        "unit": "mm",
        "icon": "mdi:arrow-expand-vertical",
        "val_tpl": "{{ value_json.layer_thickness | default(0) }}",
    },
    "normal_exposure": {
        "name": "Normal Exposure",
        "unit": "s",
        "icon": "mdi:white-balance-sunny",
        "val_tpl": "{{ value_json.normal_exposure | default(0) }}",
    },
}


def to_int(val, default=0):
    try:
        return int(float(val))
    except (ValueError, TypeError):
        return default


def to_float(val, default=0.0):
    try:
        return round(float(val), 3)
    except (ValueError, TypeError):
        return default


def publish_discovery(client: mqtt.Client):
    for sensor_id, cfg in SENSORS.items():
        disc_topic = f"{DISCOVERY_PREFIX}/sensor/{BASE_TOPIC}/{sensor_id}/config"
        payload = {
            "name": cfg["name"],
            "unique_id": f"halot_mage_s_{sensor_id}",
            "state_topic": STATE_TOPIC,
            "availability_topic": AVAILABILITY_TOPIC,
            "value_template": cfg["val_tpl"],
            "device": DEVICE_INFO,
        }
        if "unit" in cfg:
            payload["unit_of_measurement"] = cfg["unit"]
        if "icon" in cfg:
            payload["icon"] = cfg["icon"]
        if "dev_cla" in cfg:
            payload["device_class"] = cfg["dev_cla"]

        client.publish(disc_topic, json.dumps(payload), retain=True)
    logging.info("Home Assistant MQTT discovery payloads published.")


def parse_telemetry(raw_json: dict) -> dict:
    raw_status = raw_json.get("printStatus", "PRINT_GENERAL")
    mapped_status = STATUS_MAP.get(raw_status, raw_status)

    cur_layer = to_int(raw_json.get("curSliceLayer"))
    total_layers = to_int(raw_json.get("sliceLayerCount"))
    progress = round((cur_layer / total_layers) * 100.0, 1) if total_layers > 0 else 0.0
    filename = raw_json.get("filename") or "Idle"

    return {
        "status": mapped_status,
        "progress": progress,
        "current_layer": cur_layer,
        "total_layers": total_layers,
        "remaining_time": to_int(raw_json.get("printRemainTime")),
        "filename": filename,
        "resin_used": to_float(raw_json.get("resin")),
        "layer_thickness": to_float(raw_json.get("layerThickness")),
        "normal_exposure": to_float(raw_json.get("printExposure")),
    }


async def main():
    mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="halot_mage_s_bridge")
    mqtt_client.username_pw_set(MQTT_USER, MQTT_PASS)
    mqtt_client.will_set(AVAILABILITY_TOPIC, "offline", qos=1, retain=True)

    try:
        mqtt_client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
        mqtt_client.loop_start()
        publish_discovery(mqtt_client)
    except Exception as exc:
        logging.error(f"Failed to connect to MQTT broker: {exc}")
        return

    uri = f"ws://{PRINTER_IP}:{PRINTER_PORT}"
    req_payload = json.dumps({"cmd": "GET_PRINT_STATUS", "token": PRINTER_TOKEN})

    while True:
        try:
            logging.info(f"Connecting to printer WebSocket at {uri}...")
            async with websockets.connect(uri, open_timeout=5, close_timeout=2) as ws:
                logging.info("WebSocket connection established.")
                mqtt_client.publish(AVAILABILITY_TOPIC, "online", retain=True)

                while True:
                    await ws.send(req_payload)
                    raw_resp = await asyncio.wait_for(ws.recv(), timeout=10.0)
                    data = json.loads(raw_resp)

                    if data.get("printStatus") == "TOKEN_ERROR":
                        logging.error("Printer rejected token: TOKEN_ERROR. Verify PRINTER_TOKEN.")
                    else:
                        parsed = parse_telemetry(data)
                        mqtt_client.publish(STATE_TOPIC, json.dumps(parsed), retain=True)

                    await asyncio.sleep(POLL_INTERVAL)

        except Exception as err:
            logging.warning(f"Printer unreachable or connection closed ({err}). Retrying in 15s...")
            mqtt_client.publish(AVAILABILITY_TOPIC, "offline", retain=True)
            await asyncio.sleep(15)


if __name__ == "__main__":
    asyncio.run(main())
