#!/bin/sh
set -eu

set -- /etc/watch-tower-bento/http-upload.yaml
if [ -n "${WATCH_TOWER_MQTT_SOURCE_TOKEN:-}" ]; then
    set -- "$@" /etc/watch-tower-bento/mqtt.yaml
fi
if [ -n "${WATCH_TOWER_MQTT_BRIDGE_TOKEN:-}" ] && [ -n "${WATCH_TOWER_SCOPED_MQTT_BRIDGE_PASSWORD:-}" ]; then
    set -- "$@" /etc/watch-tower-bento/mqtt-scoped.yaml
fi
exec /bento -c /etc/watch-tower-bento/runtime.yaml streams --no-api --prefix-stream-endpoints=false "$@"
