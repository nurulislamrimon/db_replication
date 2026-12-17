// Runs every experiment against the live lab: node test.mjs
// Works from any healthy state and leaves the lab healthy, with a few extra rows.
import assert from 'node:assert/strict';

const URL = `${process.env.LAB ?? 'http://localhost:3000'}/api`;
const full = async () => (await fetch(`${URL}/state`)).json();
const state = async () => Object.fromEntries((await full()).nodes.map(n => [n.name, n]));
const act = async (node, action, text) => {
  const res = await fetch(`${URL}/${node}/${action}`, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ text }),
  });
  return { ok: res.ok, ...(await res.json()) };
};
const must = async (...args) => { const r = await act(...args); assert(r.ok, r.error); };
const sleep = ms => new Promise(r => setTimeout(r, ms));
const until = async (what, check) => {
  for (let i = 0; i < 90; i++) {
    if (check(await state())) return console.log('ok  ', what);
    await sleep(500);
  }
  assert.fail(`timed out: ${what}\n${JSON.stringify(await full(), null, 2)}`);
};
const leaderOf = s => Object.values(s).find(n => n.up && !n.is_replica)?.name;
const healthy = s => {
  const all = Object.values(s), leader = leaderOf(s);
  return leader && all.every(n => n.up && (n.name === leader || n.upstream === leader));
};
const newest = n => n.rows?.[0]?.body;

await until('one primary, two connected replicas', healthy);
const a = leaderOf(await state());
const [b, c] = ['primary', 'replica1', 'replica2'].filter(n => n !== a);

await must(a, 'write', 'copied');
await until('row is copied to both', s => newest(s[b]) === 'copied' && newest(s[c]) === 'copied');

const refused = await act(b, 'write', 'nope');
assert(!refused.ok && /read-only/.test(refused.error), 'replica must refuse writes');
console.log('ok   replica refuses writes');

await must(b, 'pause');
await must(a, 'write', 'lag');
await until('paused replica receives but does not apply', s =>
  newest(s[b]) === 'copied' && s[b].received > s[b].applied && newest(s[c]) === 'lag');
await must(b, 'resume');
await until('resumed replica catches up', s => newest(s[b]) === 'lag');

await must(c, 'stop');
await must(a, 'write', 'missed');
await must(c, 'start');
await until('restarted replica fetches what it missed', s => newest(s[c]) === 'missed' && s[c].upstream === a);

await must(a, 'stop');
await until('a replica takes over and the other follows it', s => {
  const l = leaderOf(s), other = l === b ? c : b;
  return !s[a].up && l && s[other].upstream === l;
});
const d = leaderOf(await state());
await must(d, 'write', 'after failover');
await must(a, 'start');
await until('old primary rejoins as a replica with the new data', s =>
  healthy(s) && leaderOf(s) === d && newest(s[a]) === 'after failover');

const others = ['primary', 'replica1', 'replica2'].filter(n => n !== d);
for (const n of others) await must(n, 'stop');
await until('both replicas are down', s => others.every(n => !s[n].up));
await must(d, 'write', 'only on the primary');
await must(d, 'stop');
await must(others[0], 'start');
await until('outdated replica is online', s => s[others[0]].up);
await sleep(6000);
assert.equal((await state())[others[0]].is_replica, true, 'must not promote a replica that missed writes');
console.log('ok   outdated replica is not promoted');
await must(d, 'start');
await must(others[1], 'start');
await until('everything recovers with no row lost', s =>
  healthy(s) && Object.values(s).every(n => newest(n) === 'only on the primary'));
