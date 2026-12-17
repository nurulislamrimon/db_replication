# Database replica lab

Three real PostgreSQL servers in Docker, and a page that shows replication live.

```
docker compose up --build     # then open http://localhost:3000
docker compose down -v        # delete everything and start fresh next time
```

The page has six experiments to try in order.

## How it works

1. The primary writes every change to a log first. PostgreSQL calls it the **WAL** (write-ahead log).
2. A new replica clones the primary's files once (`db/replica.sh`).
3. After that, the replica stays connected, **receives** new log data, and **applies** it to its own copy.
4. The gap between the primary's log position and what a replica has applied is **replication lag**.

This lab is **asynchronous**: the primary confirms a write without waiting for replicas. That is fast,
but if the primary dies suddenly, the newest writes may not have reached a replica and are lost.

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
| Promote a replica | `docker compose exec replica1 psql -U postgres -c "SELECT pg_promote()"` |

## Files

- `docker-compose.yml`: the three databases and the app
- `db/primary-init.sh`: creates the table and the account replicas log in with
- `db/replica.sh`: turns an empty server into a replica
- `app/`: the server behind the buttons, and the page
- `test.mjs`: runs every experiment automatically (`node test.mjs` on a fresh lab)
