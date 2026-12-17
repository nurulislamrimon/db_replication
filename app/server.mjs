import http from 'node:http';
import { readFileSync } from 'node:fs';
import pg from 'pg';

const NODES = ['primary', 'replica1', 'replica2'];
const page = readFileSync('index.html');

async function query(node, sql, params) {
  const client = new pg.Client({
    host: node, user: 'postgres', password: 'postgres', database: 'demo',
    connectionTimeoutMillis: 1500, query_timeout: 5000,
  });
  client.on('error', () => {}); // node stopped mid-query; the query itself rejects
  try {
    await client.connect();
    return (await client.query(sql, params)).rows;
  } finally {
    client.end().catch(() => {});
  }
}

// LSN = position in the write-ahead log (WAL). Subtracting '0/0' turns it into bytes.
const STATE_SQL = `
  SELECT r AS is_replica,
    (CASE WHEN r THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END - '0/0')::float8 AS applied,
    (CASE WHEN r THEN greatest(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()) ELSE pg_current_wal_lsn() END - '0/0')::float8 AS received,
    CASE WHEN r THEN pg_is_wal_replay_paused() ELSE false END AS paused,
    CASE WHEN NOT r THEN ('x' || left(pg_walfile_name(pg_current_wal_lsn()), 8))::bit(32)::int END AS timeline,
    (SELECT sender_host FROM pg_stat_wal_receiver WHERE status = 'streaming') AS upstream,
    (SELECT count(*)::int FROM messages) AS total,
    (SELECT coalesce(json_agg(m), '[]') FROM
      (SELECT id, body FROM messages ORDER BY id DESC LIMIT 6) m) AS rows
  FROM pg_is_in_recovery() r`;

async function nodeState(name) {
  try {
    return { name, up: true, ...(await query(name, STATE_SQL))[0] };
  } catch {
    return { name, up: false };
  }
}

function docker(node, action) {
  return new Promise((resolve, reject) => {
    http.request({
      socketPath: '/var/run/docker.sock', method: 'POST',
      path: `/containers/dbreplica-${node}/${action}`,
    }, res => {
      res.resume();
      // 304 = already in that state
      res.statusCode < 400 ? resolve() : reject(new Error(`Docker answered ${res.statusCode}`));
    }).on('error', reject).end();
  });
}

const actions = {
  async write(node, { text }) {
    if (typeof text !== 'string' || !text.trim() || text.length > 200) throw new Error('Enter 1 to 200 characters');
    // Writes to a replaced primary would be thrown away when it rejoins
    const state = nodes.find(n => n.name === node);
    if (state?.timeline && state.timeline < leader?.timeline) throw new Error(`replaced by ${leader.name}, writes refused`);
    const [row] = await query(node, 'INSERT INTO messages (body) VALUES ($1) RETURNING id', [text.trim()]);
    return `${node} saved row #${row.id}. The change goes into its log, and the log streams to connected replicas.`;
  },
  async pause(node) {
    await query(node, 'SELECT pg_wal_replay_pause()');
    return `${node} still receives the log but no longer applies it. Write some rows: its data will go stale.`;
  },
  async resume(node) {
    await query(node, 'SELECT pg_wal_replay_resume()');
    return `${node} is applying the log it had saved up, in order, until it catches up.`;
  },
  async stop(node) {
    await docker(node, 'stop');
    return `${node} was stopped. If it was the primary, a replica takes over in a few seconds.`;
  },
  async start(node) {
    await docker(node, 'start');
    return `${node} is starting. It will find the current primary, connect to it and catch up.`;
  },
};

// ---- Failover manager: what tools like Patroni do in production ----
const FAILOVER_AFTER_MS = 3000;
let nodes = [];          // latest state of every node
let leader = null;       // newest primary seen so far: { name, timeline }
let safe = [];           // replicas that were connected to the leader when it was last alive
let leaderLostAt = null;
let notice = '';
const events = [];

function log(text) {
  console.log(text);
  events.unshift({ time: Date.now(), text });
  events.length = Math.min(events.length, 8);
}

async function tick() {
  const before = Object.fromEntries(nodes.map(n => [n.name, n]));
  nodes = await Promise.all(NODES.map(nodeState));
  for (const n of nodes) {
    if (before[n.name]?.up && !n.up) log(`${n.name} went offline`);
  }

  // Each promotion raises the timeline, so the highest timeline is the real primary
  const primaries = nodes.filter(n => n.up && !n.is_replica).sort((a, b) => b.timeline - a.timeline);
  const current = primaries[0];

  if (current && current.timeline >= (leader?.timeline ?? 0)) {
    if (current.name !== leader?.name) log(`${current.name} is the primary`);
    leader = { name: current.name, timeline: current.timeline };
    leaderLostAt = null;
    notice = '';
    safe = nodes.filter(n => n.upstream === leader.name).map(n => n.name);
    for (const n of nodes) {
      if (n.upstream === leader.name && before[n.name]?.upstream !== leader.name) {
        log(`${n.name} is connected to ${leader.name} and receiving its log`);
      }
    }
    // A replaced primary came back as a primary. Restarting it makes db/node.sh rejoin it as a replica.
    for (const old of primaries.slice(1)) {
      log(`${old.name} was replaced by ${leader.name}: restarting it as a replica`);
      await docker(old.name, 'restart');
    }
    for (const n of nodes.filter(n => n.up && n.is_replica && n.upstream !== leader.name)) {
      // leader.name comes from NODES, so it is safe inside the SQL string
      await query(n.name, `ALTER SYSTEM SET primary_conninfo = 'host=${leader.name} user=replicator password=replicator'`);
      await query(n.name, 'SELECT pg_reload_conf()');
    }
    return;
  }

  if (!leader) {
    notice = 'Looking for a primary.';
    return;
  }
  if (!leaderLostAt) {
    leaderLostAt = Date.now();
    log(`No answer from primary ${leader.name}. Waiting ${FAILOVER_AFTER_MS / 1000} seconds in case it returns`);
  }
  const best = nodes.filter(n => n.up && n.is_replica && safe.includes(n.name))
    .sort((a, b) => b.received - a.received)[0];
  if (!best) {
    // Promoting a replica that missed writes would silently lose them
    notice = `No up-to-date node is online, so nothing can take over safely. Start ${[leader.name, ...safe].join(' or ')}.`;
    return;
  }
  notice = `Primary ${leader.name} is down. ${best.name} is about to take over.`;
  if (Date.now() - leaderLostAt < FAILOVER_AFTER_MS) return;
  log(`Promoting ${best.name}: it has received the most log`);
  await query(best.name, 'SELECT pg_promote(true, 4)');
}

(async function manage() {
  try { await tick(); } catch (err) { console.error('manager:', err.message); } // next tick retries
  setTimeout(manage, 700);
})();

async function readJson(req) {
  let raw = '';
  for await (const chunk of req) {
    raw += chunk;
    if (raw.length > 10_000) throw new Error('Request too large');
  }
  return JSON.parse(raw);
}

http.createServer(async (req, res) => {
  const json = (status, data) =>
    res.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(data));

  if (req.method === 'GET' && req.url === '/') {
    return res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }).end(page);
  }
  if (req.method === 'GET' && req.url === '/api/state') {
    return json(200, { nodes, events, notice });
  }
  const [, api, node, action] = req.url.split('/');
  if (req.method !== 'POST' || api !== 'api' || !NODES.includes(node) || !Object.hasOwn(actions, action)) {
    return json(404, { error: 'Not found' });
  }
  // Browsers cannot send this type cross-site without permission, so other websites can't press our buttons
  if (req.headers['content-type'] !== 'application/json') return json(415, { error: 'Send JSON' });
  try {
    json(200, { message: await actions[action](node, await readJson(req)) });
  } catch (err) {
    json(400, { error: `${node}: ${err.message}` });
  }
}).listen(3000, () => console.log('Open http://localhost:3000'));
