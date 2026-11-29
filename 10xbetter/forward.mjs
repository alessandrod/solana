import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { parseArgs } from 'node:util';
import { WebSocket } from 'ws';

export function parseReplay(line, client = 'agave') {
  const name = client === 'firedancer' ? 'firedancer-replay-slot-stats' : 'replay-slot-stats';
  const metric = line.indexOf(`datapoint: ${name} `);
  if (metric < 0) return null;
  const fields = line.slice(metric);
  const slot = fields.match(/\bslot=(\d+)i(?:\s|$)/);
  const replay = fields.match(/\breplay_us=(\d+)i(?:\s|$)/);
  if (!slot || !replay) return null;
  const sample = { client, slot: Number(slot[1]), replay_us: Number(replay[1]) };
  return Number.isSafeInteger(sample.slot) && Number.isSafeInteger(sample.replay_us) ? sample : null;
}

export function forward(logPath, url, token, client = 'agave') {
  let socket;
  let tail;
  let lines;
  let retry;
  let stopped = false;
  let delay = 1000;

  function stopTail() {
    lines?.close();
    tail?.stdout.destroy();
    tail?.kill();
    tail = null;
    lines = null;
  }

  function connect() {
    const peer = new WebSocket(url, {
      headers: { Authorization: `Bearer ${token}` },
      handshakeTimeout: 5000,
      maxPayload: 1024,
      perMessageDeflate: false,
    });
    socket = peer;
    peer.on('open', () => {
      delay = 1000;
      const child = spawn('tail', ['-n', '0', '-F', '--sleep-interval=0.05', '--', logPath], {
        stdio: ['ignore', 'pipe', 'inherit'],
      });
      tail = child;
      lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
      lines.on('line', line => {
        if (peer.readyState !== WebSocket.OPEN) return;
        const sample = parseReplay(line, client);
        if (!sample) return;
        if (peer.bufferedAmount > 0) {
          peer.terminate();
        } else {
          peer.send(JSON.stringify(sample));
        }
      });
      child.on('error', error => {
        console.error('Cannot follow log:', error.message);
        peer.close();
      });
      child.on('exit', code => {
        if (code !== null && code !== 0) console.error(`Log follower exited with code ${code}`);
        peer.close();
      });
      console.error('Connected. Following new log records.');
    });
    peer.on('error', error => console.error('Publisher connection failed:', error.message));
    peer.on('close', () => {
      stopTail();
      if (stopped) return;
      console.error(`Disconnected. Reconnecting in ${delay / 1000}s; old values will be skipped.`);
      retry = setTimeout(connect, delay);
      delay = Math.min(delay * 2, 10000);
    });
  }

  connect();
  return () => {
    stopped = true;
    clearTimeout(retry);
    stopTail();
    socket.terminate();
  };
}

if (import.meta.main) {
  const { values } = parseArgs({ options: {
    log: { type: 'string' },
    url: { type: 'string' },
    client: { type: 'string', default: 'agave' },
  } });
  if (!['agave', 'firedancer'].includes(values.client)) throw new Error('--client must be agave or firedancer');
  if (!values.log || !values.url || !process.env.INGEST_TOKEN) {
    console.error('Usage: INGEST_TOKEN=... npm run forward -- --client agave|firedancer --log /path/to/validator.log --url https://your-site.netlify.app');
    process.exit(1);
  }
  const url = new URL(values.url);
  if (url.protocol === 'https:') url.protocol = 'wss:';
  if (url.protocol === 'http:') url.protocol = 'ws:';
  if (!['wss:', 'ws:'].includes(url.protocol) || url.username || url.password ||
      (url.protocol === 'ws:' && !['localhost', '127.0.0.1', '[::1]'].includes(url.hostname))) {
    throw new Error('Use an HTTPS site URL, or HTTP on localhost.');
  }
  url.pathname = '/ingest';
  url.search = '';
  url.hash = '';
  const stop = forward(values.log, url, process.env.INGEST_TOKEN, values.client);
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
}
