// Invoke h2spec against a dedicated loopback test endpoint, not a production host.
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';
import { mkdirSync, writeFileSync, rmSync } from 'node:fs';
import { resolve } from 'node:path';

const [mode = 'async', ...specs] = process.argv.slice(2);
if (!['native', 'async'].includes(mode)) throw new Error('Use native or async');
if (specs.some(spec => !/^(generic|http2|hpack)(\/[0-9.]+)*$/.test(spec)))
  throw new Error('Expected h2spec section IDs, not additional flags');
const output = resolve(process.env.RC_RESULTS || 'build/rc', mode);
mkdirSync(output, { recursive: true });
rmSync(resolve(output, 'junit.xml'), { force: true });
const executable = mode === 'native'
  ? 'nghttp2/support/.native/conformance'
  : 'nghttp2-transport/test/build/exec/nghttp2-transport-test';
const args = mode === 'async' ? ['--serve-conformance'] : [];
const deadline = Number(process.env.H2SPEC_DEADLINE_MS || 300000);
if (!Number.isSafeInteger(deadline) || deadline <= 0) throw new Error('Invalid deadline');
const server = spawn(resolve(executable), args, { detached: true, stdio: ['ignore', 'pipe', 'pipe'] });
const serverExit = new Promise((resolve, reject) => {
  server.once('error', reject);
  server.once('close', (code, signal) => resolve({ code, signal }));
});
serverExit.catch(() => {});
const lines = createInterface({ input: server.stdout });
let client, timer;
let log = '';
let serverLog = '';
server.stderr.on('data', data => { process.stderr.write(data); serverLog += data.toString(); });

try {
  const port = await Promise.race([
    new Promise(resolve => lines.on('line', line => {
      console.log('server:', line);
      serverLog += line + '\n';
      const found = /^PORT ([0-9]+)$/.exec(line);
      if (found) resolve(Number(found[1]));
    })),
    serverExit.then(result => { throw new Error('Server exited before ready: ' + JSON.stringify(result)); }),
    new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('Server readiness timeout')), 15000); }),
  ]);
  clearTimeout(timer);
  if (port < 1 || port > 65535) throw new Error('Invalid port');
  const binary = process.env.H2SPEC || 'h2spec';
  const flags = ['--host', '127.0.0.1', '--port', String(port),
    '--timeout', process.env.H2SPEC_TIMEOUT || '2', '--junit-report', resolve(output, 'junit.xml')];
  if (process.env.H2SPEC_STRICT === '1') flags.push('--strict');
  client = spawn(binary, [...flags, ...specs], { stdio: ['ignore', 'pipe', 'pipe'] });
  for (const stream of [client.stdout, client.stderr]) {
    stream.on('data', data => { process.stdout.write(data); log += data.toString(); });
  }
  const result = await Promise.race([
    once(client, 'close').then(([code, signal]) => ({ code, signal })),
    serverExit.then(status => { throw new Error('Endpoint exited unexpectedly: ' + JSON.stringify(status)); }),
    new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('h2spec deadline exceeded')), deadline); }),
  ]);
  if (result.code !== 0 || result.signal !== null)
    throw new Error('h2spec failed: ' + JSON.stringify(result));
} finally {
  clearTimeout(timer);
  if (client && client.exitCode === null && client.signalCode === null) client.kill('SIGKILL');
  if (server.pid) {
    try { process.kill(-server.pid, 'SIGKILL'); }
    catch (err) { if (err.code !== 'ESRCH') throw err; }
  }
  writeFileSync(resolve(output, 'h2spec.log'), log);
  await serverExit.catch(() => {});
  writeFileSync(resolve(output, 'server.log'), serverLog);
  lines.close();
}
