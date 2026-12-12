[public_home_assistant_integration_guide.md](https://github.com/user-attachments/files/36270254/public_home_assistant_integration_guide.md)

# Creality Halot-Mage S 14K — Home Assistant MQTT Integration

A lightweight, asynchronous Python bridge that polls the local WebSocket API (`ws://<PRINTER_IP>:18188`) of the **Creality Halot-Mage S 14K** (tested on firmware `2.311.07`) and publishes all telemetry to **Home Assistant** via **MQTT Discovery**.

Because Halot OS does not natively support MQTT or expose a standard REST API, this script runs quietly in the background on an always-on host (Windows, Linux, or Docker) and automatically creates a **Creality Halot-Mage S** device in Home Assistant with 9 live sensors and automatic online/offline availability tracking.

---

## Exposed Home Assistant Entities

Once running, the bridge automatically registers a single device (`Creality Halot-Mage S`) under your MQTT integration with the following entities:

| Sensor Name | Raw JSON Key | Unit / Type | Notes |
| :--- | :--- | :--- | :--- |
| **Print Status** | `printStatus` | State | Maps `PRINT_GENERAL` → `Idle`, `PRINT_PROCESSING` / `PRINT_ING` → `Printing`, `PRINT_PAUSE` → `Paused`, `PRINT_STOP` → `Stopped`, `PRINT_COMPLETE` → `Complete` |
| **Print Progress** | `curSliceLayer` / `sliceLayerCount` | `%` | Calculated percentage (`round((current / total) * 100, 1)`) |
| **Current Layer** | `curSliceLayer` | `layers` | Active slice layer being exposed |
| **Total Layers** | `sliceLayerCount` | `layers` | Total layers in the active `.cxdlpv4` slice |
| **Remaining Time** | `printRemainTime` | `s` | Estimated seconds remaining (`duration` device class) |
| **Active File** | `filename` | Diagnostic | Filename of the active `.cxdlpv4` print job |
| **Resin Used** | `resin` | `mL` | Estimated resin volume for the active slice |
| **Layer Thickness** | `layerThickness` | `mm` | Configured Z layer height (e.g., `0.05`) |
| **Normal Exposure** | `printExposure` | `s` | Normal layer UV exposure time |

---

## Step 1: Extract Your Printer's Static Auth Token

On firmware `2.311.07`, sending a `GET_PRINT_STATUS` request with a plaintext password or standard MD5/SHA-256 hash returns `{"printStatus": "TOKEN_ERROR"}`. Instead, **Halot Box** authenticates using a static, Base64-encoded token derived from the 8-character password shown on your printer's touchscreen (**Settings → Network / Local Control**).

Because that token is static for a given password, you only need to capture it once:

### Option A: Windows Built-in Packet Capture (`netsh trace`) + Python
1. Open **PowerShell as Administrator** and start a capture filtered to your printer's IP address:
   ```powershell
   mkdir C:\Scripts\halot_mqtt -Force
   netsh trace start capture=yes IPv4.Address=YOUR_PRINTER_IP tracefile=C:\Scripts\halot_mqtt\halot.etl maxsize=10
   ```
2. Open **Halot Box** on your PC, open **Print Control**, and click the **Refresh (`↻`)** icon next to your printer so it queries the status once.
3. Return to PowerShell and stop the trace:
   ```powershell
   netsh trace stop
   ```
4. WebSocket frames sent from a client to a server are XOR-masked with a 4-byte key. Run this one-liner in PowerShell to unmask the outbound WebSocket frame and print your exact token:
   ```powershell
   python -c '
   data = open(r"C:\Scripts\halot_mqtt\halot.etl", "rb").read()
   for i in range(len(data) - 10):
       if data[i] == 0x81 and 0x90 <= data[i+1] <= 0xFD:
           length = data[i+1] & 0x7F
           if i + 6 + length <= len(data):
               mask = data[i+2:i+6]
               unmasked = bytes(b ^ mask[j % 4] for j, b in enumerate(data[i+6:i+6+length]))
               if b"GET_PRINT_STATUS" in unmasked:
                   print(unmasked.decode("utf-8", errors="replace"))
                   break
   '
   ```
5. Copy the `"token"` string (e.g., `xxxxxxxxxxxxxxxxxxxxxxxx==`) and delete the temporary capture files:
   ```powershell
   Remove-Item C:\Scripts\halot_mqtt\halot.etl, C:\Scripts\halot_mqtt\halot.cab -ErrorAction SilentlyContinue
   ```

### Option B: Wireshark (Windows / macOS / Linux)
1. Start a Wireshark capture filtered to `ip.addr == YOUR_PRINTER_IP && tcp.port == 18188`.
2. Refresh the printer status in **Halot Box**.
3. Click the outbound `WebSocket Text` packet (`GET_PRINT_STATUS`), expand the **WebSocket** protocol tree (Wireshark automatically unmasks the payload), and copy the `"token"` value.

---

## Step 2: Install Dependencies & Configure `halot_bridge.py`

1. Install the two required Python 3 packages:
   ```bash
   python -m pip install websockets paho-mqtt
   ```
2. Save the script below as `halot_bridge.py` (for example at `C:\Scripts\halot_mqtt\halot_bridge.py` on Windows or `/opt/halot_mqtt/halot_bridge.py` on Linux) and fill in your **User Configuration** values at the top:

```python
"""
Creality Halot-Mage S 14K -> Home Assistant MQTT Discovery Bridge
Tested on Firmware: 2.311.07
"""

import asyncio
import json
import logging
import sys
import paho.mqtt.client as mqtt
import websockets

# ==========================================
# USER CONFIGURATION — EDIT THESE VALUES
# ==========================================
PRINTER_IP = "YOUR_PRINTER_IP"          # e.g., "192.168.1.50" (set a static DHCP reservation)
PRINTER_PORT = 18188                    # Default Halot OS WebSocket port
PRINTER_TOKEN = "YOUR_BASE64_TOKEN"     # Captured from Halot Box (e.g., "abc123XYZ...==")

MQTT_BROKER = "YOUR_MQTT_BROKER_IP"     # e.g., "192.168.1.100"
MQTT_PORT = 1883
MQTT_USER = "YOUR_MQTT_USERNAME"
MQTT_PASS = "YOUR_MQTT_PASSWORD"

BASE_TOPIC = "halot_mage_s"
DISCOVERY_PREFIX = "homeassistant"
POLL_INTERVAL = 5                       # Seconds between polls
# ==========================================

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
        "val_tpl": "{{ value_json.status }}",
    },
    "progress": {
        "name": "Print Progress",
        "unit": "%",
        "icon": "mdi:progress-clock",
        "val_tpl": "{{ value_json.progress }}",
    },
    "current_layer": {
        "name": "Current Layer",
        "unit": "layers",
        "icon": "mdi:layers-outline",
        "val_tpl": "{{ value_json.current_layer }}",
    },
    "total_layers": {
        "name": "Total Layers",
        "unit": "layers",
        "icon": "mdi:layers",
        "val_tpl": "{{ value_json.total_layers }}",
    },
    "remaining_time": {
        "name": "Remaining Time",
        "unit": "s",
        "dev_cla": "duration",
        "icon": "mdi:timer-sand",
        "val_tpl": "{{ value_json.remaining_time }}",
    },
    "filename": {
        "name": "Active File",
        "icon": "mdi:file-cad-box",
        "val_tpl": "{{ value_json.filename }}",
    },
    "resin_used": {
        "name": "Resin Used",
        "unit": "mL",
        "icon": "mdi:bottle-tonic",
        "val_tpl": "{{ value_json.resin_used }}",
    },
    "layer_thickness": {
        "name": "Layer Thickness",
        "unit": "mm",
        "icon": "mdi:arrow-expand-vertical",
        "val_tpl": "{{ value_json.layer_thickness }}",
    },
    "normal_exposure": {
        "name": "Normal Exposure",
        "unit": "s",
        "icon": "mdi:white-balance-sunny",
        "val_tpl": "{{ value_json.normal_exposure }}",
    },
}


def to_int(val, default=0) -> int:
    try:
        return int(float(val))
    except (ValueError, TypeError):
        return default


def to_float(val, default=0.0) -> float:
    try:
        return round(float(val), 3)
    except (ValueError, TypeError):
        return default


def publish_discovery(client: mqtt.Client):
    for sensor_id, cfg in SENSORS.items():
        disc_topic = f"{DISCOVERY_PREFIX}/sensor/{BASE_TOPIC}/{sensor_id}/config"
        payload = {
            "name": cfg["name"],
            "unique_id": f"{BASE_TOPIC}_{sensor_id}",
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
    logging.info("Published Home Assistant MQTT discovery configurations.")


def parse_telemetry(raw_json: dict) -> dict:
    raw_status = raw_json.get("printStatus", "PRINT_GENERAL")
    mapped_status = STATUS_MAP.get(raw_status, raw_status)

    cur_layer = to_int(raw_json.get("curSliceLayer"))
    total_layers = to_int(raw_json.get("sliceLayerCount"))
    progress = round((cur_layer / total_layers) * 100.0, 1) if total_layers > 0 else 0.0

    filename = raw_json.get("filename") or "Unknown"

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
    mqtt_client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2, client_id="halot_mage_s_bridge"
    )
    mqtt_client.username_pw_set(MQTT_USER, MQTT_PASS)
    mqtt_client.will_set(AVAILABILITY_TOPIC, "offline", qos=1, retain=True)

    mqtt_client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    mqtt_client.loop_start()
    publish_discovery(mqtt_client)

    uri = f"ws://{PRINTER_IP}:{PRINTER_PORT}"
    req_payload = json.dumps({"cmd": "GET_PRINT_STATUS", "token": PRINTER_TOKEN})

    while True:
        try:
            async with websockets.connect(uri, open_timeout=5, close_timeout=2) as ws:
                logging.info(f"Connected to printer at {uri}")
                mqtt_client.publish(AVAILABILITY_TOPIC, "online", retain=True)

                while True:
                    await ws.send(req_payload)
                    raw_resp = await asyncio.wait_for(ws.recv(), timeout=10.0)
                    data = json.loads(raw_resp)

                    if data.get("printStatus") == "TOKEN_ERROR":
                        logging.error("Printer returned TOKEN_ERROR — verify PRINTER_TOKEN.")
                    else:
                        parsed = parse_telemetry(data)
                        mqtt_client.publish(STATE_TOPIC, json.dumps(parsed), retain=True)

                    await asyncio.sleep(POLL_INTERVAL)
        except Exception as err:
            logging.warning(f"Printer offline or unreachable ({err}); retrying in 15s...")
            mqtt_client.publish(AVAILABILITY_TOPIC, "offline", retain=True)
            await asyncio.sleep(15)


if __name__ == "__main__":
    asyncio.run(main())
```

---

## Step 3: Run Automatically in the Background

### Option A: Windows Task Scheduler (Headless via `pythonw.exe`)
Run this in an **Administrator PowerShell** prompt to run the bridge silently at boot:

```powershell
$pythonw = (Get-Command pythonw.exe).Source
$action = New-ScheduledTaskAction -Execute $pythonw -Argument "C:\Scripts\halot_mqtt\halot_bridge.py" -WorkingDirectory "C:\Scripts\halot_mqtt"
$trigger = New-ScheduledTaskTrigger -AtStartup
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Days 0) -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1)

Register-ScheduledTask -TaskName "Halot Mage S MQTT Bridge" -Action $action -Trigger $trigger -Settings $settings -User "SYSTEM" -RunLevel Highest -Force
Start-ScheduledTask -TaskName "Halot Mage S MQTT Bridge"
```

### Option B: Linux / Raspberry Pi (`systemd` Service)
Create `/etc/systemd/system/halot-mqtt.service`:

```ini
[Unit]
Description=Creality Halot-Mage S MQTT Bridge
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=/usr/bin/python3 /opt/halot_mqtt/halot_bridge.py
WorkingDirectory=/opt/halot_mqtt
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Enable and start it:
```bash
sudo systemctl daemon-reload
sudo systemctl enable --now halot-mqtt.service
```

---

## Step 4: Verify in Home Assistant
1. Ensure the **MQTT** integration is configured in Home Assistant (**Settings → Devices & services → MQTT**) and connected to your Mosquitto broker.
2. Open **MQTT → Devices → Creality Halot-Mage S**—all 9 sensors will appear automatically and switch to `Unavailable` ~15 seconds after the printer is powered off.
3. Assign a **Static DHCP Reservation** for `YOUR_PRINTER_IP` in your router so the printer's Wi-Fi IP never changes.
