#!/bin/sh
set -eu

set -- /etc/watch-tower-bento/http-upload.yaml
if [ -n "${WATCH_TOWER_BENTO_MQTT_BROKER:-}" ]; then
    : "${WATCH_TOWER_MQTT_SOURCE_TOKEN:?Set the MQTT source token}"
    set -- "$@" /etc/watch-tower-bento/mqtt.yaml
fi
if [ -n "${WATCH_TOWER_BENTO_SCOPED_BROKER:-}" ]; then
    : "${WATCH_TOWER_MQTT_BRIDGE_TOKEN:?Set the scoped MQTT bridge token}"
    : "${WATCH_TOWER_SCOPED_MQTT_BRIDGE_PASSWORD:?Set the scoped MQTT bridge password}"
    set -- "$@" /etc/watch-tower-bento/mqtt-scoped.yaml
fi
exec /bento -c /etc/watch-tower-bento/runtime.yaml streams --no-api --prefix-stream-endpoints=false "$@"
