#!/bin/sh
# Runs once, when the primary's data folder is empty.
set -e

psql -v ON_ERROR_STOP=1 -U postgres -d demo <<'SQL'
-- The account replicas log in with to read the log stream
CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replicator';
CREATE TABLE messages (
  id serial PRIMARY KEY,
  body text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO messages (body) VALUES ('hello from the primary');
SQL

# Allow that account to connect for replication
echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
