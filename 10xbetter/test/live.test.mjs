import assert from 'node:assert/strict';
import { once } from 'node:events';
import { appendFile, mkdtemp, rename, rm, truncate, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { WebSocket } from 'ws';
import { forward, parseReplay } from '../forward.mjs';
import { createRelay } from '../netlify/server/index.mjs';

const token = 'test-ingest-secret';
const record = (slot, duration = 10321) => `[INFO solana_metrics::metrics] datapoint: replay-slot-stats slot=${slot}i replay_us=${duration}i total_transactions=20i\n`;

async function waitFor(condition) {
  const deadline = Date.now() + 4000;
  while (!condition()) {
    assert(Date.now() < deadline, 'Timed out waiting for a live event');
    await delay(20);
  }
}

async function open(url, options) {
  const socket = new WebSocket(url, options);
  await once(socket, 'open');
  const samples = [];
  socket.on('message', data => samples.push(JSON.parse(data.toString())));
  return { socket, samples };
}

test('reads the exact replay_us field as integer microseconds', () => {
  assert.deepEqual(parseReplay(record(123)), { client: 'agave', slot: 123, replay_us: 10321 });
  assert.deepEqual(parseReplay(record(124, 0)), { client: 'agave', slot: 124, replay_us: 0 });
  assert.equal(parseReplay('datapoint: replay-slot-stats slot=123i execute_us=10000i'), null);
  assert.equal(parseReplay('datapoint: replay-slot-stats slot=123i task_submission_us=10000i'), null);
  assert.equal(parseReplay('datapoint: other slot=123i replay_us=10000i'), null);
  assert.equal(parseReplay('datapoint: replay-slot-stats slot=123i replay_us=-1i'), null);
  assert.equal(parseReplay('datapoint: replay-slot-stats slot=123i replay_us=9007199254740992i'), null);
  const firedancer = record(125).replace('replay-slot-stats', 'firedancer-replay-slot-stats');
  assert.deepEqual(parseReplay(firedancer, 'firedancer'), { client: 'firedancer', slot: 125, replay_us: 10321 });
  assert.equal(parseReplay(firedancer), null);
  assert.equal(parseReplay(record(125), 'firedancer'), null);
});

for (const client of ['agave', 'firedancer']) {
  test(`streams only fresh ${client} log records, including after reconnect`, { timeout: 20000 }, async t => {
    const line = slot => client === 'agave' ? record(slot) : record(slot).replace('replay-slot-stats', 'firedancer-replay-slot-stats');
    const directory = await mkdtemp(join(tmpdir(), '10xbetter-'));
    const log = join(directory, 'agave.log');
    await writeFile(log, line(1));
    let relay = createRelay(token);
    relay.server.listen(0, '127.0.0.1');
    await once(relay.server, 'listening');
    const port = relay.server.address().port;
    const url = `ws://127.0.0.1:${port}`;
    const clients = [];
    const viewer = await open(`${url}/live`);
    clients.push(viewer.socket);
    const stop = forward(log, `${url}/ingest`, token, client);
    t.after(async () => {
      stop();
      for (const client of clients) client.terminate();
      relay.close();
      await rm(directory, { recursive: true, force: true });
    });

    async function publish(slot) {
      for (let i = 0; i < 30 && !viewer.samples.some(sample => sample.slot === slot); i++) {
        await appendFile(log, line(slot));
        await delay(50);
      }
      assert(viewer.samples.some(sample => sample.slot === slot));
    }
    await publish(2);
    assert(!viewer.samples.some(sample => sample.slot === 1), 'Existing file contents must be skipped');

    const second = await open(`${url}/live`);
    clients.push(second.socket);
    await delay(100);
    assert.equal(second.samples.length, 0, 'New viewers must not receive previous samples');
    await appendFile(log, line(3).trimEnd().replace('10321i', '10321'));
    await delay(100);
    assert(!viewer.samples.some(sample => sample.slot === 3), 'Partial lines must wait for completion');
    await appendFile(log, '\n');
    await delay(100);
    assert(!viewer.samples.some(sample => sample.slot === 3), 'Invalid numeric suffix must be skipped');
    await appendFile(log, line(4).slice(0, -1));
    await delay(100);
    assert(!viewer.samples.some(sample => sample.slot === 4));
    await appendFile(log, '\n');
    await waitFor(() => second.samples.some(sample => sample.slot === 4));
    assert.deepEqual(second.samples.find(sample => sample.slot === 4), { client, slot: 4, replay_us: 10321 });

    await rename(log, `${log}.1`);
    await writeFile(log, '');
    await publish(5);
    await truncate(log, 0);
    await delay(150);
    await publish(6);

    const closed = once(viewer.socket, 'close');
    const serverClosed = once(relay.server, 'close');
    relay.close();
    await Promise.all([closed, serverClosed]);
    await appendFile(log, line(7));
    relay = createRelay(token);
    relay.server.listen(port, '127.0.0.1');
    await once(relay.server, 'listening');
    const after = await open(`${url}/live`);
    clients.push(after.socket);
    await delay(1300);
    assert.equal(after.samples.length, 0, 'Disconnected values must not be replayed');
    for (let i = 0; i < 30 && !after.samples.length; i++) {
      await appendFile(log, line(8));
      await delay(50);
    }
    assert(after.samples.length > 0, 'Fresh values must resume after reconnect');
    assert(after.samples.every(sample => sample.slot === 8));
  });
}

test('authenticates producers and keeps viewers read-only', { timeout: 5000 }, async t => {
  const relay = createRelay(token);
  relay.server.listen(0, '127.0.0.1');
  await once(relay.server, 'listening');
  const url = `ws://127.0.0.1:${relay.server.address().port}`;
  t.after(relay.close);

  const unauthorized = new WebSocket(`${url}/ingest`);
  await assert.rejects(once(unauthorized, 'open'), /401/);
  const viewer = await open(`${url}/live`);
  const viewerClosed = once(viewer.socket, 'close');
  viewer.socket.send(JSON.stringify({ client: 'agave', slot: 100, replay_us: 10000 }));
  assert.equal((await viewerClosed)[0], 1008);

  const producer = await open(`${url}/ingest`, { headers: { Authorization: `Bearer ${token}` } });
  const receiver = await open(`${url}/live`);
  t.after(() => receiver.socket.terminate());
  producer.socket.send(JSON.stringify({ client: 'firedancer', slot: 100, replay_us: 7654 }));
  await waitFor(() => receiver.samples.length === 1);
  assert.deepEqual(receiver.samples[0], { client: 'firedancer', slot: 100, replay_us: 7654 });
  const invalidClosed = once(producer.socket, 'close');
  producer.socket.send(JSON.stringify({ client: 'agave', slot: 100, replay_us: -1 }));
  assert.equal((await invalidClosed)[0], 1008);
  const response = await fetch(url.replace('ws:', 'http:'));
  assert.equal(response.status, 200);
  assert((await response.text()).includes('Slot execution'));
});
