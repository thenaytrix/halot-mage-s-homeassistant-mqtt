"""Creality Halot-Mage S to Home Assistant bridge (MQTT discovery).

Runs as a Home Assistant app. It keeps one connection open to the printer,
asks for its status every few seconds and publishes only what changed.
"""

import asyncio
import json
import logging
import os
import signal
import time
import urllib.request
from base64 import b64encode

import paho.mqtt.client as mqtt
import websockets
from Crypto.Cipher import DES
from Crypto.Util.Padding import pad

OPTIONS_FILE = os.environ.get("OPTIONS_FILE", "/data/options.json")
SUPERVISOR_URL = os.environ.get("SUPERVISOR_URL", "http://supervisor")
PRINTER_PORT = int(os.environ.get("PRINTER_PORT", "18188"))

# How long the printer may be silent before it is reported as offline.
OFFLINE_AFTER = float(os.environ.get("OFFLINE_AFTER", "60"))
# No reply for this long means the connection is dead, so open a new one.
REPLY_TIMEOUT = float(os.environ.get("REPLY_TIMEOUT", "15"))
# Waits between connection attempts. The first is short, so the printer's
# regular disconnects are never noticed; the last is for a printer that is off.
RETRY_WAITS = (1, 2, 5, 10, 15, 30)

BASE = "halot_mage_s"
STATE_TOPIC = f"{BASE}/state"
AVAILABILITY_TOPIC = f"{BASE}/availability"
COMMAND_TOPIC = f"{BASE}/command"
DISCOVERY = "homeassistant"

STATUS = {
    "PRINT_GENERAL": "Idle",
    "PRINT_PROCESSING": "Printing",
    "PRINT_ING": "Printing",
    "PRINTING": "Printing",
    "PRINT_PAUSING": "Paused",
    "PRINT_PAUSE": "Paused",
    "PRINT_STOPING": "Stopping",  # the printer's own spelling
    "PRINT_STOPPING": "Stopping",
    "PRINT_STOP": "Stopped",
    "PRINT_COMPLETING": "Completing",
    "PRINT_COMPLETE": "Complete",
}

# A button only does something while the printer is in one of these states.
COMMANDS = {
    "PRINT_PAUSE": {"Printing"},
    "PRINT_RESUME": {"Paused"},
    "PRINT_STOP": {"Printing", "Paused"},
}

DEVICE = {
    "identifiers": ["creality_halot_mage_s_14k"],
    "name": "Creality Halot-Mage S",
    "model": "Halot-Mage S 14K",
    "manufacturer": "Creality",
}

# id: (name, icon, unit, device class)
SENSORS = {
    "status": ("Print Status", "mdi:printer-3d", None, None),
    "progress": ("Print Progress", "mdi:progress-clock", "%", None),
    "current_layer": ("Current Layer", "mdi:layers-outline", "layers", None),
    "total_layers": ("Total Layers", "mdi:layers", "layers", None),
    "remaining_time": ("Remaining Time", "mdi:timer-sand", "s", "duration"),
    "filename": ("Active File", "mdi:file-cad-box", None, None),
    "resin_used": ("Resin Used", "mdi:bottle-tonic", "mL", None),
    "layer_thickness": ("Layer Thickness", "mdi:arrow-expand-vertical", "mm", None),
    "normal_exposure": ("Normal Exposure", "mdi:white-balance-sunny", "s", None),
}
BUTTONS = {
    "pause": ("Pause Print", "mdi:pause", "PRINT_PAUSE"),
    "resume": ("Resume Print", "mdi:play", "PRINT_RESUME"),
    "stop": ("Stop Print", "mdi:stop", "PRINT_STOP"),
}

log = logging.getLogger("halot")


class TokenRejected(Exception):
    """The printer did not accept the password or token."""


def make_token(password: str) -> str:
    """Turn the printer's password into the token Halot printers expect."""
    cipher = DES.new(bytes.fromhex("6138356539643638"), DES.MODE_ECB)
    return b64encode(cipher.encrypt(pad(password.encode(), DES.block_size))).decode()


def number(value, digits=3):
    try:
        result = round(float(value), digits)
        return result if result == result and abs(result) != float("inf") else 0
    except (TypeError, ValueError):
        return 0


def parse(data: dict) -> dict:
    layer = int(number(data.get("curSliceLayer")))
    total = int(number(data.get("sliceLayerCount")))
    raw = str(data["printStatus"])
    return {
        "status": STATUS.get(raw, raw),
        "progress": round(layer / total * 100, 1) if total > 0 else 0.0,
        "current_layer": layer,
        "total_layers": total,
        "remaining_time": int(number(data.get("printRemainTime"))),
        "filename": data.get("filename") or "None",
        "resin_used": float(number(data.get("resin"))),
        "layer_thickness": float(number(data.get("layerThickness"))),
        "normal_exposure": float(number(data.get("printExposure"))),
    }


class Bridge:
    def __init__(self, options: dict, broker: dict):
        self.uri = f"ws://{options['printer_ip'].strip()}:{PRINTER_PORT}"
        self.token = (options.get("printer_token") or "").strip() or make_token(
            options.get("printer_password") or ""
        )
        self.interval = options.get("update_seconds", 5)
        self.loop = asyncio.get_running_loop()
        self.commands: asyncio.Queue = asyncio.Queue()
        self.ws = None
        self.state = None
        self.online = None  # None: not known yet
        self.last_heard = time.monotonic()
        self.odd_replies = 0

        self.mqtt = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2, client_id="halot_bridge_app"
        )
        if broker.get("username"):
            self.mqtt.username_pw_set(broker["username"], broker.get("password"))
        if broker.get("ssl"):
            self.mqtt.tls_set()
        self.mqtt.will_set(AVAILABILITY_TOPIC, "offline", qos=1, retain=True)
        self.mqtt.on_connect = self.on_mqtt_connect
        self.mqtt.on_message = self.on_mqtt_message
        self.mqtt.reconnect_delay_set(1, 30)
        self.mqtt.connect_async(broker["host"], int(broker["port"]), keepalive=60)

    # --- Home Assistant side -------------------------------------------------

    def on_mqtt_connect(self, client, userdata, flags, reason, properties):
        if reason.is_failure:
            log.error("The MQTT broker refused the connection: %s", reason)
            return
        client.subscribe([(COMMAND_TOPIC, 1), (f"{DISCOVERY}/status", 0)])
        self.loop.call_soon_threadsafe(self.publish_all)

    def on_mqtt_message(self, client, userdata, msg):
        text = msg.payload.decode("utf-8", "replace").strip()
        if msg.topic == COMMAND_TOPIC:
            # A stored message could stop a print long after the button press.
            if not msg.retain:
                self.loop.call_soon_threadsafe(self.queue_command, text)
        elif text == "online":  # Home Assistant restarted
            self.loop.call_soon_threadsafe(self.publish_all)

    def publish_all(self):
        common = {"availability_topic": AVAILABILITY_TOPIC, "device": DEVICE}
        for key, (name, icon, unit, device_class) in SENSORS.items():
            config = {
                "name": name,
                "unique_id": f"{BASE}_{key}",
                "state_topic": STATE_TOPIC,
                "value_template": "{{ value_json.%s | default('unknown') }}" % key,
                "icon": icon,
                **common,
            }
            if unit:
                config["unit_of_measurement"] = unit
            if device_class:
                config["device_class"] = device_class
            self.send(f"{DISCOVERY}/sensor/{BASE}/{key}/config", json.dumps(config))
        for key, (name, icon, payload) in BUTTONS.items():
            config = {
                "name": name,
                "unique_id": f"{BASE}_{key}",
                "command_topic": COMMAND_TOPIC,
                "payload_press": payload,
                "icon": icon,
                **common,
            }
            self.send(f"{DISCOVERY}/button/{BASE}/{key}/config", json.dumps(config))
        if self.state:
            self.send(STATE_TOPIC, json.dumps(self.state))
        if self.online is not None:
            self.send(AVAILABILITY_TOPIC, "online" if self.online else "offline")

    def send(self, topic, payload):
        # While the broker is away nothing is queued; publish_all catches up.
        if self.mqtt.is_connected():
            self.mqtt.publish(topic, payload, qos=1, retain=True)

    def set_online(self, online: bool):
        if online != self.online:
            self.online = online
            self.send(AVAILABILITY_TOPIC, "online" if online else "offline")
            log.info("Printer is %s", "online" if online else "offline")

    def set_state(self, state: dict):
        if state != self.state:
            if not self.state or state["status"] != self.state["status"]:
                log.info("Status: %s", state["status"])
            self.state = state
            self.send(STATE_TOPIC, json.dumps(state))

    # --- Printer side --------------------------------------------------------

    def queue_command(self, command: str):
        allowed = COMMANDS.get(command)
        status = self.state["status"] if self.state else None
        if allowed is None:
            log.warning("Ignored an unknown command")
        elif self.ws is None or status not in allowed:
            log.warning("Ignored %s: printer is %s", command,
                        status if self.ws else "not connected")
        else:
            self.commands.put_nowait((command, time.monotonic()))

    def handle(self, raw):
        try:
            data = json.loads(raw)
        except ValueError:
            data = None
        status = data.get("printStatus") if isinstance(data, dict) else None
        if status == "TOKEN_ERROR":
            raise TokenRejected
        if not status:
            # Never guess "Idle": that could make a running print look finished.
            self.odd_replies += 1
            if self.odd_replies >= 3 and self.state:
                self.set_state({**self.state, "status": "unknown"})
            return
        self.odd_replies = 0
        self.last_heard = time.monotonic()
        self.set_state(parse(data))
        self.set_online(True)

    async def request(self, command):
        await self.ws.send(json.dumps({"cmd": command, "token": self.token}))

    async def ask(self):
        """Ask for the status regularly, and pass on button presses at once."""
        while True:
            await self.request("GET_PRINT_STATUS")
            try:
                command, pressed = await asyncio.wait_for(
                    self.commands.get(), self.interval
                )
            except asyncio.TimeoutError:
                continue
            if time.monotonic() - pressed < 10:
                log.info("Sending %s", command)
                await self.request(command)
                await asyncio.sleep(1)

    async def listen(self):
        while True:
            self.handle(await asyncio.wait_for(self.ws.recv(), REPLY_TIMEOUT))

    async def session(self):
        async with websockets.connect(
            self.uri, open_timeout=5, close_timeout=2, ping_interval=None,
            compression=None, proxy=None, max_size=2**20,
        ) as ws:
            self.ws = ws
            try:
                async with asyncio.TaskGroup() as tasks:
                    tasks.create_task(self.listen())
                    tasks.create_task(self.ask())
            finally:
                self.ws = None
                while not self.commands.empty():
                    self.commands.get_nowait()

    async def printer_loop(self):
        attempt = 0
        while True:
            started = time.monotonic()
            try:
                await self.session()
            except* TokenRejected:
                log.error("The printer rejected the password. Check it in the "
                          "app's Configuration tab.")
                self.set_online(False)
                attempt = len(RETRY_WAITS) - 1
            except* (OSError, asyncio.TimeoutError,
                     websockets.exceptions.WebSocketException) as group:
                error = group.exceptions[0]
                while isinstance(error, BaseExceptionGroup):
                    error = error.exceptions[0]
                if self.last_heard > started:
                    attempt = 0
                    log.info("Connection ended after %.0f s (%s); reconnecting",
                             time.monotonic() - started, error or type(error).__name__)
            await asyncio.sleep(RETRY_WAITS[attempt])
            attempt = min(attempt + 1, len(RETRY_WAITS) - 1)

    async def offline_watch(self):
        while True:
            await asyncio.sleep(min(5, OFFLINE_AFTER / 4))
            if time.monotonic() - self.last_heard > OFFLINE_AFTER:
                self.set_online(False)

    async def run(self):
        self.mqtt.loop_start()
        stop = asyncio.Event()
        for sig in (signal.SIGTERM, signal.SIGINT):
            self.loop.add_signal_handler(sig, stop.set)
        jobs = [asyncio.create_task(job) for job in
                (self.printer_loop(), self.offline_watch(), stop.wait())]
        done, _ = await asyncio.wait(jobs, return_when=asyncio.FIRST_COMPLETED)
        for job in jobs:
            job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
        if self.mqtt.is_connected():
            info = self.mqtt.publish(AVAILABILITY_TOPIC, "offline", qos=1, retain=True)
            await asyncio.to_thread(info.wait_for_publish, 3)
        self.mqtt.disconnect()
        self.mqtt.loop_stop()
        for job in done:
            job.result()  # an unexpected error ends the app with a clear log


def get_broker() -> dict:
    """Ask Home Assistant for the MQTT login, so nobody has to type it in."""
    request = urllib.request.Request(
        f"{SUPERVISOR_URL}/services/mqtt",
        headers={"Authorization": f"Bearer {os.environ.get('SUPERVISOR_TOKEN', '')}"},
    )
    with urllib.request.urlopen(request, timeout=10) as reply:
        return json.load(reply)["data"]


async def main():
    with open(OPTIONS_FILE, encoding="utf-8") as file:
        options = json.load(file)
    if not options.get("printer_ip", "").strip():
        raise SystemExit("Enter the printer's IP address in the Configuration tab.")
    if not (options.get("printer_password") or options.get("printer_token")):
        raise SystemExit("Enter the printer's password in the Configuration tab.")
    await Bridge(options, get_broker()).run()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(main())
