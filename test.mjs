// Runs every experiment against the live lab: node test.mjs
// Needs a fresh lab, and leaves it failed over. Reset with: docker compose down -v
import assert from 'node:assert/strict';

const URL = 'http://localhost:3000/api';
const state = async () => Object.fromEntries((await (await fetch(`${URL}/state`)).json()).map(n => [n.name, n]));
const act = async (node, action, text) => {
  const res = await fetch(`${URL}/${node}/${action}`, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ text }),
  });
  return { ok: res.ok, ...(await res.json()) };
};
const must = async (...args) => { const r = await act(...args); assert(r.ok, r.error); };
const until = async (what, check) => {
  for (let i = 0; i < 60; i++) {
    if (check(await state())) return console.log('ok  ', what);
    await new Promise(r => setTimeout(r, 500));
  }
  assert.fail(`timed out: ${what}\n${JSON.stringify(await state(), null, 2)}`);
};

await until('both replicas stream from primary', s => s.replica1.upstream === 'primary' && s.replica2.upstream === 'primary');

await must('primary', 'write', 'copied');
await until('row is copied to both', s => [s.replica1, s.replica2].every(r => r.rows[0].body === 'copied'));

const refused = await act('replica1', 'write', 'nope');
assert(!refused.ok && /read-only/.test(refused.error), 'replica must refuse writes');
console.log('ok   replica refuses writes:', refused.error);

assert(!(await act('replica1', 'promote')).ok, 'must not promote while a primary is alive');
console.log('ok   promote refused while primary is alive');

await must('replica1', 'pause');
await must('primary', 'write', 'lag');
await until('paused replica receives but does not apply', s =>
  s.replica1.rows[0].body === 'copied' && s.replica1.received > s.replica1.applied && s.replica2.rows[0].body === 'lag');
await must('replica1', 'resume');
await until('resumed replica catches up', s => s.replica1.rows[0].body === 'lag');

await must('replica2', 'stop');
await must('primary', 'write', 'missed');
await must('replica2', 'start');
await until('restarted replica fetches what it missed', s => s.replica2.up && s.replica2.rows[0].body === 'missed');

await must('primary', 'stop');
await until('primary is down', s => !s.primary.up && s.replica1.up);
await must('replica1', 'promote');
await must('replica2', 'follow');
await must('replica1', 'write', 'after failover');
await until('replica2 follows the new primary', s => s.replica2.upstream === 'replica1' && s.replica2.rows[0].body === 'after failover');

await must('primary', 'start');
await until('old primary returns: split brain', s => s.primary.up && !s.primary.is_replica && !s.replica1.is_replica);
