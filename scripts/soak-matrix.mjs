// Record every process outcome, including teardown signals and wall deadlines.
import { spawnSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';

const [binary = 'nghttp2-transport/test/build/exec/nghttp2-transport-test'] = process.argv.slice(2);
function positive(name, fallback) {
  const n = Number(process.env[name] || fallback);
  if (!Number.isSafeInteger(n) || n <= 0) throw new Error('Invalid ' + name);
  return n;
}
const workers = (process.env.TRANSPORT_WORKERS || '1 2 4 8').trim().split(/\s+/).map(Number);
if (workers.some(n => !Number.isSafeInteger(n) || n <= 0)) throw new Error('Invalid worker count');
const cycles = positive('SOAK_CYCLES', 25);
const batches = positive('SOAK_BATCHES', 20);
const repeats = positive('SOAK_REPEATS', 3);
const teardown = positive('TEARDOWN_REPEATS', 25);
const tcp = positive('TCP_ROUNDTRIPS', 50);
const deadline = positive('SOAK_TIMEOUT_MS', 1800000);
const out = resolve(process.env.RC_RESULTS || 'build/rc', 'soak');
mkdirSync(out, {recursive:true});
const results = [];
for (const worker of workers) {
  const modes = [
    {name:'suite', args:[], repeats:1},
    {name:'soak', args:['--soak', String(cycles), String(batches)], repeats},
    {name:'tcp-repeat', args:['--tcp-roundtrips', String(tcp)], repeats:1},
    {name:'scheduler-local', args:['--scheduler-only'], repeats:teardown},
    {name:'scheduler-upstream', args:['--upstream-scheduler-only'], repeats:teardown},
  ];
  for (const mode of modes) for (let i=1; i<=mode.repeats; i++) {
    const before = Date.now();
    const r = spawnSync(resolve(binary), mode.args, {
      env:{...process.env, IDRIS2_ASYNC_THREADS:String(worker)},
      encoding:'utf8', timeout:deadline, killSignal:'SIGKILL', maxBuffer:32*1024*1024,
    });
    const log = resolve(out, worker + '-' + mode.name + '-' + i + '.log');
    writeFileSync(log, (r.stdout || '') + (r.stderr || ''));
    const result = {worker, mode:mode.name, iteration:i, code:r.status, signal:r.signal,
      error:r.error?.code || null, elapsed_ms:Date.now()-before, log,
      passed:!r.error && r.status === 0 && !r.signal};
    results.push(result);
    // Persist even if a later test crashes or the user interrupts the matrix.
    writeFileSync(resolve(out,'results.json'), JSON.stringify({cycles,batches,repeats,teardown,tcp,results},null,2));
    console.log(JSON.stringify(result));
  }
}
const failures = results.filter(r => !r.passed);
console.log('SOAK processes=' + results.length + ' failures=' + failures.length);
if (failures.length) process.exitCode=1;
