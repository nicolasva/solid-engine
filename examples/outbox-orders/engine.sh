#!/bin/sh
# The first start attaches the source to the engine (steps 4 and 5 of the installation); the others only serve it.
set -eu
files=/etc/solid-engine
cat "$files/engine.toml" "$files/source.toml" > /tmp/with-source.toml
if [ ! -e /var/lib/solid-engine/attached ]; then
  if [ ! -e /var/lib/solid-engine/data/INCARNATION ]; then
    solid-engine-server --config "$files/engine.toml" & server=$!
    while [ ! -S /run/solid-engine/engine.sock ]; do kill -0 "$server" && sleep 0.1; done
    kill -TERM "$server"
    wait "$server"
  fi
  source=$(psql -XAt -h /var/run/postgresql -U solid_engine postgres -c 'SELECT source_id FROM app.solid_engine_outbox_source')
  solid-engine-server --config /tmp/with-source.toml --outbox shop --attach --confirm "$source"
  touch /var/lib/solid-engine/attached
fi
exec solid-engine-server --config /tmp/with-source.toml
