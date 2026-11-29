import { onShutdown } from '@netlify/server';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { WebSocket, WebSocketServer } from 'ws';

const assets = new Map([
  ['/', ['index.html', 'text/html; charset=utf-8']],
  ['/app.js', ['app.js', 'text/javascript; charset=utf-8']],
  ['/style.css', ['style.css', 'text/css; charset=utf-8']],
]);

export function createRelay(token) {
  const viewers = new Set();
  const sockets = new WebSocketServer({ noServer: true, maxPayload: 1024, perMessageDeflate: false });
  const server = createServer(async (request, response) => {
    const asset = assets.get(request.url);
    if (request.method !== 'GET' || !asset) {
      response.writeHead(404).end();
      return;
    }
    try {
      const body = await readFile(new URL(`../../public/${asset[0]}`, import.meta.url));
      response.writeHead(200, { 'Content-Type': asset[1], 'Cache-Control': 'no-store' }).end(body);
    } catch (error) {
      console.error('Cannot read page asset:', error.message);
      response.writeHead(500).end();
    }
  });

  server.on('upgrade', (request, connection, head) => {
    if (request.url !== '/live' && request.url !== '/ingest') {
      connection.end('HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n');
      return;
    }
    if (request.url === '/ingest' && (!token || request.headers.authorization !== `Bearer ${token}`)) {
      connection.end('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n');
      return;
    }
    sockets.handleUpgrade(request, connection, head, socket => {
      socket.on('error', () => socket.terminate());
      socket.alive = true;
      socket.on('pong', () => { socket.alive = true; });
      if (request.url === '/live') {
        viewers.add(socket);
        socket.on('close', () => viewers.delete(socket));
        socket.on('message', () => socket.close(1008, 'Viewers are read-only'));
        return;
      }

      socket.on('message', (data, binary) => {
        let sample;
        try {
          sample = JSON.parse(data.toString());
        } catch {
          socket.close(1007, 'Invalid JSON');
          return;
        }
        if (binary || !['agave', 'firedancer'].includes(sample?.client) || !Number.isSafeInteger(sample.slot) || sample.slot < 0 ||
            !Number.isSafeInteger(sample.replay_us) || sample.replay_us < 0) {
          socket.close(1008, 'Expected a client, slot, and replay_us');
          return;
        }
        const message = JSON.stringify({ client: sample.client, slot: sample.slot, replay_us: sample.replay_us });
        for (const viewer of viewers) {
          if (viewer.readyState !== WebSocket.OPEN) continue;
          if (viewer.bufferedAmount > 0) {
            viewer.terminate();
          } else {
            viewer.send(message);
          }
        }
      });
    });
  });

  const heartbeat = setInterval(() => {
    for (const socket of sockets.clients) {
      if (!socket.alive) {
        socket.terminate();
      } else {
        socket.alive = false;
        socket.ping();
      }
    }
  }, 25000);
  heartbeat.unref();

  function close() {
    clearInterval(heartbeat);
    for (const socket of sockets.clients) socket.close(1012, 'Server restarting');
    sockets.close();
    server.close();
  }
  server.on('close', () => clearInterval(heartbeat));
  return { server, close };
}

const relay = createRelay(process.env.INGEST_TOKEN);
onShutdown(relay.close);
export default relay.server;

if (import.meta.main) {
  const port = Number(process.env.PORT || 3000);
  relay.server.listen(port, '127.0.0.1', () => console.log(`http://localhost:${port}`));
  process.once('SIGINT', relay.close);
  process.once('SIGTERM', relay.close);
}
