#!/bin/sh
set -eu
install -d -m 0700 -o postgres -g postgres /run/watch-tower-db
install -m 0600 -o postgres -g postgres /run/secrets/db-server-key /run/watch-tower-db/server.key
install -m 0644 -o postgres -g postgres /run/secrets/db-server-cert /run/watch-tower-db/server.crt
exec docker-entrypoint.sh "$@"
