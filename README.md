# Database replica lab

Three real PostgreSQL servers in Docker, and a page that shows replication live.

```
docker compose up --build     # then open http://localhost:3000
docker compose down -v        # delete everything and start fresh next time
```

The page has seven experiments to try in order.

## How it works

1. The primary writes every change to a log first. PostgreSQL calls it the **WAL** (write-ahead log).
2. A new replica clones the primary's files once (`db/node.sh`).
3. After that, the replica stays connected, **receives** new log data, and **applies** it to its own copy.
4. The gap between the primary's log position and what a replica has applied is **replication lag**.

This lab is **asynchronous**: the primary confirms a write without waiting for replicas. That is fast,
but if the primary dies suddenly, the newest writes may not have reached a replica and are lost.

## Automatic failover

PostgreSQL does not switch primaries by itself. Something outside it has to decide. Here that is the
failover manager in `app/server.mjs`, a small version of what tools like Patroni do:

- **Primary down for 3 seconds:** promote the connected replica that received the most log, then point the other replica at it.
- **Old primary comes back:** `db/node.sh` sees a newer primary, copies its data and joins as a replica.
- **Every live replica missed writes:** promote nobody, because that would silently lose data.

Each promotion raises a counter called the **timeline**. The highest timeline is the real primary.

Simplified here: there is only one manager, so if the app is down, nothing fails over. A real setup runs
several that vote, and makes sure the old primary is cut off first. Without that, two databases can accept
writes for a moment (**split brain**), and the old one's extra writes are dropped when it rejoins.

**When to use replicas:** to spread out reads, and to have a spare if the primary fails.
**When not to:** they don't speed up writes, and they aren't backups. A `DELETE` is copied too.

## See the same thing in the terminal

| Experiment | Command |
|---|---|
| Write to the primary | `docker compose exec primary psql -U postgres demo -c "INSERT INTO messages (body) VALUES ('hi')"` |
| Read from a replica | `docker compose exec replica1 psql -U postgres demo -c "SELECT * FROM messages"` |
| Ask the primary who is connected | `docker compose exec primary psql -U postgres -x -c "SELECT application_name, state, sent_lsn, replay_lsn FROM pg_stat_replication"` |
| Pause / resume applying | `docker compose exec replica1 psql -U postgres -c "SELECT pg_wal_replay_pause()"` (or `_resume()`) |
| Stop / start a database | `docker compose stop replica2` / `docker compose start replica2` |
| Watch the failover manager | `docker compose logs -f app` |

## Files

- `docker-compose.yml`: the three databases and the app
- `db/primary-init.sh`: creates the table and the account replicas log in with
- `db/node.sh`: runs at every start and decides whether the server is a primary or a replica
- `app/`: the server behind the buttons, the failover manager, and the page
- `test.mjs`: runs every experiment automatically (`node test.mjs`, it adds a few rows)
