# Changelog

## 1.0.0

- First version that runs as a Home Assistant app.
- Logs in with the printer's password. A captured token is optional.
- Reconnects quickly, so regular disconnects no longer show as offline.
- Unclear replies show as "unknown" instead of "Idle".
- Plain words for the stopping and completing statuses.
- Pause, Resume and Stop buttons, with checks against accidental presses.
- Sends updates only when something changes.
