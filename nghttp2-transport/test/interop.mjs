// Optional external process interoperability checks, no npm packages required.
// All listeners are loopback-only and use public test TLS credentials.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import http2 from 'node:http2';
import tls from 'node:tls';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

const executable = fileURLToPath(new URL('./build/exec/nghttp2-transport-test', import.meta.url));
const ca = readFileSync(new URL('./fixtures/root.pem', import.meta.url));
const cert = readFileSync(new URL('./fixtures/leaf.pem', import.meta.url));
const key = readFileSync(new URL('./fixtures/public-test-key.pem', import.meta.url));
const markers = [11, 22, 33, 44];
const chunkSize = 4096;
const chunks = 20;
const timeoutMs = 90_000;

/** Reject a scenario that has not completed within its wall clock deadline. */
async function within(label, action) {
  let timer;
  try {
    return await Promise.race([
      action(),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(label + ' timed out')), timeoutMs);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

/** Start the Idris executable and independently observe readiness and exit. */
function launch(args) {
  const child = spawn(executable, args, { stdio: ['ignore', 'pipe', 'inherit'] });
  const lines = createInterface({ input: child.stdout });
  let publishPort, rejectPort;
  const port = new Promise((resolve, reject) => {
    publishPort = resolve;
    rejectPort = reject;
  });
  const finished = new Promise((resolve, reject) => {
    child.once('error', reject);
    child.once('close', (code, signal) => {
      if (code === 0 && signal === null) resolve();
      else reject(new Error(`Idris child failed: code=${code}, signal=${signal}`));
    });
  });
  lines.on('line', line => {
    console.log('  Idris:', line);
    const match = /^PORT ([0-9]+)$/.exec(line);
    if (match) publishPort(Number(match[1]));
  });
  finished.then(
    () => rejectPort(new Error('Idris child exited before reporting a port')),
    rejectPort,
  );
  // Consumers may wait for readiness before awaiting the exit promise.
  port.catch(() => {});
  finished.catch(() => {});
  return {
    port, finished,
    async stop() {
      if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
      await finished.catch(() => {});
      lines.close();
    },
  };
}

/** Write bounded chunks while respecting Node's stream backpressure. */
async function send(stream, marker) {
  const payload = Buffer.alloc(chunkSize, marker);
  for (let i = 0; i < chunks; i++) {
    if (!stream.write(payload)) await once(stream, 'drain');
  }
  stream.end();
}

/** Verify a complete full-duplex response, including status and trailers. */
async function request(session, secure, marker) {
  const stream = session.request({
    ':method': 'POST',
    ':scheme': secure ? 'https' : 'http',
    ':authority': 'tls.example.test',
    ':path': '/echo',
  });
  let count = 0;
  let status;
  let trailer;
  let valid = true;
  stream.on('response', headers => { status = headers[':status']; });
  stream.on('trailers', headers => { trailer = headers['x-end']; });
  stream.on('data', data => {
    count += data.length;
    valid &&= data.every(byte => byte === marker);
  });
  const ended = once(stream, 'end');
  try {
    await Promise.all([send(stream, marker), ended]);
    assert.equal(status, 200);
    assert.equal(trailer, 'yes');
    assert.equal(count, chunkSize * chunks);
    assert.equal(valid, true);
  } catch (error) {
    stream.destroy();
    throw error;
  }
}

/** Drive an Idris server using the independent Node HTTP/2 client API. */
async function nodeClient(secure) {
  const child = launch([secure ? '--serve-tls' : '--serve-tcp']);
  let session, tlsSocket;
  const errors = [];
  try {
    await within('Node client', async () => {
      const port = await child.port;
      session = http2.connect(`${secure ? 'https' : 'http'}://127.0.0.1:${port}`,
        secure ? { createConnection: () => {
          tlsSocket = tls.connect({ host: '127.0.0.1', port, ca, servername: 'tls.example.test',
            ALPNProtocols: ['h2'], minVersion: 'TLSv1.3', allowHalfOpen: true });
          return tlsSocket;
        } } : {});
      // Keep session-level failures observable even between stream promises.
      session.on('error', error => errors.push(error));
      const connected = once(session, 'connect');
      const goaway = once(session, 'goaway');
      // The HTTP/2 session can destroy its socket on GOAWAY. Explicitly
      // initiate TLS close_notify on the retained socket before that happens.
      if (secure) session.prependOnceListener('goaway', () => tlsSocket.end());
      goaway.catch(() => {});
      await connected;
      if (secure) {
        assert.equal(session.alpnProtocol, 'h2');
        assert.equal(session.socket.authorized, true);
      }
      await Promise.all(markers.map(marker => request(session, secure, marker)));
      const [code] = await goaway;
      assert.equal(code, http2.constants.NGHTTP2_NO_ERROR);
      await child.finished;
      assert.deepEqual(errors, []);
    });
  } finally {
    session?.destroy();
    await child.stop();
  }
}

/** Serve responses using Node without the Idris driver or transport adapters. */
async function nodeServer(secure) {
  const server = secure
    ? http2.createSecureServer({ key, cert, minVersion: 'TLSv1.3', allowHTTP1: false })
    : http2.createServer();
  const sessions = new Set();
  const received = [];
  const errors = [];
  let child;
  server.on('session', session => {
    sessions.add(session);
    session.on('error', error => errors.push(error));
    session.on('close', () => sessions.delete(session));
  });
  server.on('stream', (stream, headers) => {
    let count = 0;
    let marker;
    let valid = true;
    stream.on('error', error => errors.push(error));
    if (headers[':method'] !== 'POST' || headers[':path'] !== '/echo') {
      errors.push(new Error('Unexpected request headers'));
    }
    stream.respond({ ':status': 200 }, { waitForTrailers: true });
    stream.on('wantTrailers', () => stream.sendTrailers({ 'x-end': 'yes' }));
    stream.on('data', data => {
      if (marker === undefined && data.length) marker = data[0];
      valid &&= data.every(byte => byte === marker);
      count += data.length;
    });
    stream.on('end', () => received.push({ count, marker, valid }));
    stream.pipe(stream);
  });
  try {
    await within('Node server', async () => {
      server.listen(0, '127.0.0.1');
      await once(server, 'listening');
      child = launch([secure ? '--client-tls' : '--client-tcp', String(server.address().port)]);
      await child.finished;
      assert.deepEqual(received.map(x => x.marker).sort((a, b) => a - b), markers);
      for (const value of received) {
        assert.equal(value.count, chunkSize * chunks);
        assert.equal(value.valid, true);
      }
      assert.deepEqual(errors, []);
    });
  } finally {
    await child?.stop();
    for (const session of sessions) session.destroy();
    await new Promise(resolve => server.close(resolve));
  }
}

for (const secure of [false, true]) {
  console.log(`External Node client -> Idris ${secure ? 'TLS' : 'TCP'} server`);
  await nodeClient(secure);
  console.log(`Idris ${secure ? 'TLS' : 'TCP'} client -> external Node server`);
  await nodeServer(secure);
}
console.log('PASS: external HTTP/2 interoperability (TCP and TLS, both directions)');
