FROM python:3.13-alpine

LABEL io.hass.type="app"

RUN pip install --no-cache-dir --no-compile \
    websockets==15.0.1 paho-mqtt==2.1.0 pycryptodome==3.23.0

COPY halot_bridge.py /app/halot_bridge.py

ENV PYTHONUNBUFFERED=1
CMD ["python3", "/app/halot_bridge.py"]
