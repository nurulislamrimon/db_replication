#!/bin/sh
# Every database container starts here and works out its own role.
set -e
export PGPASSWORD=postgres PGCONNECT_TIMEOUT=2

# Timeline = a counter PostgreSQL raises at each promotion. The highest one is the newest primary.
# Prints "<timeline> <host>" for the newest primary among the other nodes, if any.
find_primary() {
  for host in primary replica1 replica2; do
    [ "$host" = "$NODE_NAME" ] && continue
    psql -h "$host" -U postgres -d demo -tA -F ' ' -c "
      SELECT ('x' || left(pg_walfile_name(pg_current_wal_lsn()), 8))::bit(32)::int, '$host'
      WHERE NOT pg_is_in_recovery()" 2>/dev/null || true
  done | sort -n | tail -1
}

# -R writes standby.signal ("I am a replica") and the primary's address
clone_from() {
  echo "Copying all data from $1"
  chmod 700 "$PGDATA"
  pg_basebackup -D "$PGDATA" -R -X stream -c fast \
    -d "host=$1 user=replicator password=replicator"
}

if [ ! -f "$PGDATA/PG_VERSION" ]; then
  # Empty server: copy the live primary, or be the first primary
  found=$(find_primary)
  if [ -n "$found" ]; then
    clone_from "${found#* }"
  elif [ "$NODE_NAME" != primary ]; then
    echo "No primary to copy from yet"; exit 1
  fi
elif [ ! -f "$PGDATA/standby.signal" ]; then
  # I was a primary. Did someone replace me while I was down?
  found=$(find_primary)
  mine=$(pg_controldata | sed -n "s/^Latest checkpoint's TimeLineID: *//p")
  if [ -n "$found" ] && [ "${found%% *}" -gt "$mine" ]; then
    echo "${found#* } replaced me. Rejoining as its replica."
    # shortcut: full re-copy, dropping writes only this node had; use pg_rewind for big databases
    find "$PGDATA" -mindepth 1 -delete
    clone_from "${found#* }"
  fi
fi

# wal_keep_size: keep old log around so a stopped replica can catch up later.
# docker-entrypoint.sh creates the database first if the folder is still empty.
exec docker-entrypoint.sh postgres -c cluster_name="$NODE_NAME" -c wal_keep_size=256MB
