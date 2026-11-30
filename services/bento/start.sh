#!/bin/sh
set -eu

set --
if [ -n "${WATCH_TOWER_MQTT_SOURCE_TOKEN:-}" ]; then
    set -- "$@" /etc/watch-tower-bento/mqtt.yaml
fi
if [ -n "${WATCH_TOWER_MQTT_BRIDGE_TOKEN:-}" ] && [ -n "${WATCH_TOWER_SCOPED_MQTT_BRIDGE_PASSWORD:-}" ]; then
    set -- "$@" /etc/watch-tower-bento/mqtt-scoped.yaml
fi
if [ "${WATCH_TOWER_TELEGRAF_INTAKE:-0}" = 1 ]; then
    set -- "$@" /etc/watch-tower-bento/telegraf.yaml
fi
if [ "${WATCH_TOWER_HEVY_SYNC:-0}" = 1 ]; then
    : "${WATCH_TOWER_HEVY_API_KEY:?Set the Hevy API key}"
    : "${WATCH_TOWER_HEVY_ACCOUNT_ID:?Set the Hevy account ID}"
    : "${WATCH_TOWER_HEVY_SOURCE_TOKEN:?Claim a managed Watch Tower source}"
    : "${WATCH_TOWER_HEVY_DOMAIN:?Set the registered Watch Tower domain}"
    : "${WATCH_TOWER_HEVY_SOURCE_ID:?Set the claimed Watch Tower source ID}"
    : "${WATCH_TOWER_HEVY_RECORD_TYPE:?Set the registered record type}"
    set -- "$@" /etc/watch-tower-bento/hevy-poll.yaml
    if [ -n "${WATCH_TOWER_HEVY_WEBHOOK_SECRET:-}" ]; then
        set -- "$@" /etc/watch-tower-bento/hevy-webhook.yaml /etc/watch-tower-bento/hevy-sync.yaml
    fi
fi
if [ "${WATCH_TOWER_LIFTOSAUR_SYNC:-0}" = 1 ]; then
    : "${WATCH_TOWER_LIFTOSAUR_API_KEY:?Set the Liftosaur API key}"
    : "${WATCH_TOWER_LIFTOSAUR_SOURCE_TOKEN:?Claim a managed Watch Tower source}"
    : "${WATCH_TOWER_LIFTOSAUR_DOMAIN:?Set the registered Watch Tower domain}"
    : "${WATCH_TOWER_LIFTOSAUR_SOURCE_ID:?Set the claimed Watch Tower source ID}"
    : "${WATCH_TOWER_LIFTOSAUR_RECORD_TYPE:?Set the registered record type}"
    set -- "$@" /etc/watch-tower-bento/liftosaur-sync.yaml
fi
exec /bento -c /etc/watch-tower-bento/runtime.yaml -r /etc/watch-tower-bento/resources.yaml streams --no-api --prefix-stream-endpoints=false "$@"
