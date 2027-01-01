# Halot Resin Printer Bridge

Shows a Creality Halot-Mage S in Home Assistant over your own network. No Creality cloud is used.

## Before you start

- The **Mosquitto broker** app must be installed and running.
- Reserve the printer's IP address in your router so it doesn't change.
- **If you already run `halot_bridge.py` on a computer, stop it first.** Two copies would contradict each other.

## Setup

1. Open the **Configuration** tab.
2. Enter the printer's IP address and the password shown on its screen (Settings, Network).
3. Save, then start the app.
4. The printer appears under **Settings > Devices & services > MQTT**.

The MQTT login is filled in automatically.

If the log says the password was rejected, capture the token from Halot Box and enter it as **Printer token**.

## Good to know

- The printer closes its connection regularly. The app reconnects by itself and reports the printer as offline only after 60 seconds of silence.
- Pause works only while printing, Resume only while paused, and Stop only while printing or paused.
- "Stopping" and "Completing" are shown in plain words. Older versions showed `PRINT_STOPING` and `PRINT_COMPLETING`, so update any automation that uses those.
- Treat the token like a password. It can be turned back into your printer's password.
