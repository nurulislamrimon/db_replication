#!/bin/sh
set -e

# First start only: clone the primary's whole data folder.
# -R writes standby.signal ("I am a replica") and the primary's address.
if [ ! -f "$PGDATA/PG_VERSION" ]; then
  chmod 700 "$PGDATA"
  pg_basebackup -D "$PGDATA" -R -X stream -c fast \
    -d "host=primary user=replicator password=replicator"
fi

# From here Postgres streams every new change from the primary.
exec postgres -c cluster_name="$NODE_NAME" -c wal_keep_size=256MB
