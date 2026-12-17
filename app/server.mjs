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
    (CASE WHEN r THEN pg_last_wal_receive_lsn() ELSE pg_current_wal_lsn() END - '0/0')::float8 AS received,
    CASE WHEN r THEN pg_is_wal_replay_paused() ELSE false END AS paused,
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

const livePrimaries = async () =>
  (await Promise.all(NODES.map(nodeState))).filter(n => n.up && !n.is_replica).map(n => n.name);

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
    return `${node} is offline. The other nodes keep the data they already have.`;
  },
  async start(node) {
    await docker(node, 'start');
    return `${node} is starting. A replica asks for the log from where it left off.`;
  },
  async promote(node) {
    const live = await livePrimaries();
    if (live.length) throw new Error(`${live.join(' and ')} still accepts writes. Stop it first, or two databases would accept different data.`);
    const [{ ok }] = await query(node, 'SELECT pg_promote(true, 4) AS ok');
    if (!ok) throw new Error(`${node} was asked to promote but has not finished yet`);
    return `${node} is now the primary and accepts writes. Point the other replica at it with "Follow new primary".`;
  },
  async follow(node) {
    const live = await livePrimaries();
    if (live.length !== 1) throw new Error(`Need exactly one live primary to follow, found ${live.length}`);
    // live[0] comes from NODES, so it is safe inside the SQL string
    await query(node, `ALTER SYSTEM SET primary_conninfo = 'host=${live[0]} user=replicator password=replicator'`);
    await query(node, 'SELECT pg_reload_conf()');
    return `${node} was told to stream from ${live[0]}. An arrow appears once it connects.`;
  },
};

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
    return json(200, await Promise.all(NODES.map(nodeState)));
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
