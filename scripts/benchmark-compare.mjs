// Compare independently built executables, alternating order each repetition.
import { spawnSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';

const [mode, baseline, candidate] = process.argv.slice(2);
if (!['native', 'transport'].includes(mode) || !baseline || !candidate)
  throw new Error('Usage: benchmark-compare.mjs native|transport BASELINE CANDIDATE');
const repeats = Number(process.env.BENCH_REPEATS || 5);
const workers = mode === 'native' ? [1]
  : (process.env.TRANSPORT_WORKERS || '1 2 4 8').trim().split(/\s+/).map(Number);
if (!Number.isSafeInteger(repeats) || repeats < 3 || workers.some(n => !Number.isSafeInteger(n) || n < 1))
  throw new Error('Invalid repetition or worker count');
const args = mode === 'native' ? [process.env.NATIVE_BENCH_ROUNDS || '16384'] : ['--benchmark'];
const timeout = Number(process.env.BENCH_TIMEOUT_MS || 180000);
const out = resolve(process.env.RC_RESULTS || 'build/rc', 'benchmark-' + mode);
mkdirSync(out, { recursive: true });
const results = [];
const metricNames = mode === 'native'
  ? ['bytes_per_second', 'elapsed_ns']
  : ['bytes_per_second', 'elapsed_ns', 'p50_ns', 'p95_ns', 'managed_allocated_bytes', 'gc_cycles'];
function run(label, file, worker, iteration) {
  const r = spawnSync(resolve(file), args, {
    env: { ...process.env, IDRIS2_ASYNC_THREADS: String(worker) },
    encoding: 'utf8', timeout, killSignal: 'SIGKILL', maxBuffer: 10 * 1024 * 1024,
  });
  writeFileSync(resolve(out, label + '-' + worker + '-' + iteration + '.log'),
    (r.stdout || '') + (r.stderr || ''));
  if (r.error || r.status !== 0 || r.signal) throw new Error(label + ' failed: ' + (r.error || r.signal || r.status));
  const rows = (r.stdout || '').split('\n').filter(line => line.startsWith('BENCH ')).map(line => {
    const [, scheme, ...fields] = line.trim().split(/\s+/);
    const metrics = Object.fromEntries(fields.map(field => {
      const [key, raw] = field.split('=');
      return [key, Number(raw)];
    }));
    for (const metric of metricNames)
      if (!Number.isFinite(metrics[metric]) || metrics[metric] < 0) throw new Error('Missing metric ' + metric);
    return { label, worker, iteration, scheme, ...metrics };
  });
  const expected = mode === 'native' ? ['native'] : ['http', 'https'];
  if (rows.length !== expected.length || !expected.every(s => rows.some(r => r.scheme === s)))
    throw new Error('Missing or duplicate benchmark rows: ' + label);
  return rows;
}
const median = values => {
  const sorted = [...values].sort((a,b) => a-b);
  const mid = Math.floor(sorted.length/2);
  return sorted.length % 2 ? sorted[mid] : (sorted[mid-1]+sorted[mid])/2;
};
for (const worker of workers) {
  // Warm up both executables, with identical workload and environment.
  run('baseline-warm', baseline, worker, 0);
  run('candidate-warm', candidate, worker, 0);
  for (let i=1; i<=repeats; i++) {
    const order = i % 2 ? [['baseline',baseline],['candidate',candidate]]
      : [['candidate',candidate],['baseline',baseline]];
    for (const [label, file] of order) results.push(...run(label,file,worker,i));
  }
}
const summary = [];
for (const worker of workers) {
  for (const scheme of mode === 'native' ? ['native'] : ['http','https']) {
    const group = results.filter(r => r.worker === worker && r.scheme === scheme);
    const workload = mode === 'native' ? ['payload_bytes'] : ['streams','duplex_bytes'];
    for (const field of workload) {
      const count = group[0][field];
      if (!Number.isSafeInteger(count) || count <= 0 || group.some(r => r[field] !== count))
        throw new Error('Incomparable workload: ' + field);
    }
    for (const metric of metricNames) {
      const old = median(group.filter(r => r.label === 'baseline').map(r => r[metric]));
      const next = median(group.filter(r => r.label === 'candidate').map(r => r[metric]));
      summary.push({worker, scheme, metric, baseline:old, candidate:next,
        change_percent: old ? (next-old)*100/old : null});
    }
  }
}
writeFileSync(resolve(out, 'measurements.json'), JSON.stringify({
  mode, baseline:resolve(baseline), candidate:resolve(candidate), args, repeats, results, summary
}, null, 2));
console.table(summary);
